import asyncio
import logging
import os
import signal
import sys
import threading
import time as _time
from datetime import time
from typing import Optional

from telegram import Update
from telegram.ext import ApplicationBuilder, CallbackQueryHandler, CommandHandler, ContextTypes, MessageHandler, filters
from telegram.request import HTTPXRequest

from bot_admin import failed_command, getocr_command, help_command, language_command, setmessageid_command, status_command, tag_command, untag_command
from bot_common import BotDeps
from bot_media import handle_photo
from bot_ocr import ocr_command, scheduled_ocr_task
from bot_search import find_command, random_command
from bot_ui import create_handle_find_page_callback
from config import (
    BOT_TOKEN,
    DB_PATH,
    IMAGE_DOWNLOAD_PATH,
    LOG_FILE_PATH,
    OCR_SCHEDULED_TIME,
    TELEGRAM_PROXY_URL,
    WATCHDOG_CHECK_INTERVAL,
    WATCHDOG_ENABLED,
    WATCHDOG_STALE_SECONDS,
    WATCHDOG_STARTUP_GRACE_SECONDS,
)
from image_searcher import ImageSimilaritySearcher


for _path in (DB_PATH, LOG_FILE_PATH):
    _parent = os.path.dirname(os.path.abspath(_path))
    if _parent:
        os.makedirs(_parent, exist_ok=True)


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE_PATH),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

logging.getLogger('httpx').setLevel(logging.WARNING)
logging.getLogger('httpcore').setLevel(logging.WARNING)

# 代理断开长轮询连接是已知的瞬时问题（PTB 会自动重试），降级为单行 WARNING。
_TRANSIENT_NETWORK_MARKERS = (
    'Server disconnected without sending a response',
    'RemoteProtocolError',
    'ReadError',
    'ConnectError',
    'PoolTimeout',
    'Error while getting Updates',
    'timed out',
    'timedout',
)


def _is_transient_network_error(error: Exception) -> bool:
    text = f"{error.__class__.__name__}: {error}".lower()
    return any(marker.lower() in text for marker in _TRANSIENT_NETWORK_MARKERS)


class _TransientNetworkLogFilter(logging.Filter):
    """把长轮询代理断线的 ERROR + traceback 降级为单行 WARNING。"""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno < logging.ERROR:
            return True

        message = record.getMessage()
        exc_text = ''
        if record.exc_info and record.exc_info[1] is not None:
            exc_text = str(record.exc_info[1])
        combined = f"{message} {exc_text}".lower()

        if any(marker.lower() in combined for marker in _TRANSIENT_NETWORK_MARKERS):
            record.levelno = logging.WARNING
            record.levelname = 'WARNING'
            record.exc_info = None
            record.exc_text = None
        return True


_transient_network_filter = _TransientNetworkLogFilter()
logging.getLogger('telegram.ext._updater').addFilter(_transient_network_filter)
# Handler-level filter also covers PTB sub-loggers that bypass the updater logger.
for _log_handler in logging.getLogger().handlers:
    _log_handler.addFilter(_transient_network_filter)


# 心跳：只记录成功返回的 get_updates，用来判断长轮询是否事实上已死。
_PROCESS_START = _time.monotonic()
_poll_heartbeat_lock = threading.Lock()
_last_poll_success = 0.0
_poll_seen = False


def _record_poll_success() -> None:
    global _last_poll_success, _poll_seen
    with _poll_heartbeat_lock:
        _last_poll_success = _time.monotonic()
        _poll_seen = True


class _HeartbeatHTTPXRequest(HTTPXRequest):
    """get_updates 专用的请求类，在每次请求成功后刷新心跳。"""

    async def do_request(self, *args, **kwargs):
        result = await super().do_request(*args, **kwargs)
        _record_poll_success()
        return result


def _watchdog_loop() -> None:
    while True:
        _time.sleep(WATCHDOG_CHECK_INTERVAL)
        now = _time.monotonic()
        with _poll_heartbeat_lock:
            seen = _poll_seen
            last_success = _last_poll_success
        if seen:
            if now - last_success > WATCHDOG_STALE_SECONDS:
                os._exit(1)
        elif now - _PROCESS_START > WATCHDOG_STARTUP_GRACE_SECONDS:
            os._exit(1)


def start_watchdog() -> None:
    if not WATCHDOG_ENABLED:
        return
    threading.Thread(target=_watchdog_loop, name="poll-watchdog", daemon=True).start()


searcher = ImageSimilaritySearcher(db_path=DB_PATH)
os.makedirs(IMAGE_DOWNLOAD_PATH, exist_ok=True)
logger.info(f"Image download path: {IMAGE_DOWNLOAD_PATH}")
logger.info(f"OCR mode: {searcher.ocr_mode} (enabled={searcher.ocr_enabled})")
deps = BotDeps(searcher=searcher, logger=logger)


# 入口文件只保留共享依赖初始化、handler wiring 和 polling 生命周期管理。
def bind_handler(handler, deps: BotDeps):
    async def wrapped(update, context):
        started = _time.perf_counter()
        try:
            return await handler(deps, update, context)
        finally:
            elapsed_ms = (_time.perf_counter() - started) * 1000
            logger.info(f"Handler timing: {handler.__name__} took {elapsed_ms:.1f} ms")
    return wrapped


def parse_scheduled_time(time_str: str) -> Optional[time]:
    try:
        hour, minute = map(int, time_str.split(':'))
        utc_hour = (hour - 8) % 24
        utc_time = time(hour=utc_hour, minute=minute)

        logger.info(f"Scheduled time converted: Beijing {time_str} -> UTC {utc_time.strftime('%H:%M')}")
        return utc_time
    except (ValueError, AttributeError):
        logger.error(f"Invalid time format: {time_str}. Expected HH:MM")
        return None


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    error = context.error
    if isinstance(error, Exception) and _is_transient_network_error(error):
        logger.warning(
            f"Transient Telegram network error: {error.__class__.__name__}: {error}. "
            "PTB will retry automatically."
        )
        return

    logger.error(f"Update {update} caused error {error}", exc_info=error)


def signal_handler(signum, frame):
    logger.info(f"收到信号 {signum}，正在关闭机器人...")
    sys.exit(0)


def create_application():
    request_kwargs = dict(
        connection_pool_size=30,
        read_timeout=45.0,
        write_timeout=45.0,
        connect_timeout=45.0,
        pool_timeout=20.0,
        http_version="1.1",
    )
    get_updates_kwargs = dict(
        connection_pool_size=20,
        read_timeout=90.0,
        write_timeout=45.0,
        connect_timeout=45.0,
        pool_timeout=20.0,
        http_version="1.1",
    )
    if TELEGRAM_PROXY_URL:
        # 显式代理优先；未设置时 httpx 仍会读取 HTTP(S)_PROXY / ALL_PROXY。
        request_kwargs['proxy'] = TELEGRAM_PROXY_URL
        get_updates_kwargs['proxy'] = TELEGRAM_PROXY_URL
        logger.info("Using explicit Telegram proxy from TELEGRAM_PROXY_URL.")

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .request(HTTPXRequest(**request_kwargs))
        .get_updates_request(_HeartbeatHTTPXRequest(**get_updates_kwargs))
        .build()
    )

    app.add_error_handler(error_handler)

    app.add_handler(CallbackQueryHandler(create_handle_find_page_callback(deps), pattern=r"^(find_page|find_random):"))
    app.add_handler(CommandHandler('find', bind_handler(find_command, deps)))
    app.add_handler(CommandHandler('r', bind_handler(random_command, deps)))
    app.add_handler(CommandHandler('ocr', bind_handler(ocr_command, deps)))
    app.add_handler(CommandHandler('tag', bind_handler(tag_command, deps)))
    app.add_handler(CommandHandler('untag', bind_handler(untag_command, deps)))
    app.add_handler(CommandHandler('link', bind_handler(setmessageid_command, deps)))
    app.add_handler(CommandHandler('getocr', bind_handler(getocr_command, deps)))
    app.add_handler(CommandHandler('failed', bind_handler(failed_command, deps)))
    app.add_handler(CommandHandler('status', bind_handler(status_command, deps)))
    app.add_handler(CommandHandler('s', bind_handler(status_command, deps)))
    app.add_handler(CommandHandler('help', bind_handler(help_command, deps)))
    app.add_handler(CommandHandler('language', bind_handler(language_command, deps)))
    app.add_handler(CommandHandler('lang', bind_handler(language_command, deps)))
    app.add_handler(MessageHandler(filters.PHOTO, bind_handler(handle_photo, deps)))

    if searcher.ocr_enabled:
        scheduled_ocr_time = parse_scheduled_time(OCR_SCHEDULED_TIME)
        if scheduled_ocr_time:
            job_queue = app.job_queue
            job_queue.run_daily(
                lambda context: scheduled_ocr_task(deps, context),
                time=scheduled_ocr_time,
                name="daily_ocr_task"
            )
            logger.info(f"✅ Scheduled daily OCR task at Beijing time {OCR_SCHEDULED_TIME} (UTC {scheduled_ocr_time.strftime('%H:%M')})")
        else:
            logger.warning(f"Failed to parse OCR scheduled time: {OCR_SCHEDULED_TIME}")
    else:
        logger.info(f"OCR is disabled (mode={searcher.ocr_mode}); daily OCR task not scheduled.")

    return app


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    start_watchdog()

    logger.info("Starting bot...")
    logger.info("🤖 机器人启动中...")

    retry_count = 0
    max_retries = 10
    base_retry_interval = 15
    application = None

    while True:
        try:
            # run_polling(close_loop=True) 会关闭事件循环；Python 3.9 的 get_event_loop()
            # 仍返回已关闭的 loop，因此每轮重试前必须换新 loop。
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

            if application is None or retry_count > 0:
                logger.info(f"创建新的Application实例 (重试次数: {retry_count})...")
                application = create_application()

            logger.info("开始polling...")
            application.run_polling(
                allowed_updates=Update.ALL_TYPES,
                drop_pending_updates=False,
                bootstrap_retries=-1,
            )
            break
        except KeyboardInterrupt:
            logger.info("收到键盘中断信号，正在优雅关闭...")
            break
        except Exception as e:
            retry_count += 1
            error_name = e.__class__.__name__
            error_msg = str(e)
            logger.error(f"Polling出错 ({retry_count}/{max_retries}): {error_name}: {error_msg}", exc_info=True)
            application = None

            if retry_count >= max_retries:
                logger.error(f"已达到最大重试次数({max_retries})，停止bot")
                break

            retry_interval = min(base_retry_interval * (2 ** (retry_count - 1)), 300)
            logger.info(f"{retry_interval}秒后尝试重新启动polling（指数退避）...")
            import time as _time
            _time.sleep(retry_interval)
