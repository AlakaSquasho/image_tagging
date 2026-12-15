# config.py

import os

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def _env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    return value.strip() if value and value.strip() else default


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if not value or not value.strip():
        return default
    try:
        return int(value.strip())
    except ValueError:
        raise ValueError(f"Environment variable {name} must be an integer, got: {value!r}")


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if not value or not value.strip():
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


# Telegram Bot 配置
BOT_TOKEN = _env_str("BOT_TOKEN", "123:abc")  # 替换为你的 Bot Token
ALLOWED_USER_ID = _env_int("ALLOWED_USER_ID", 123456)  # 替换为你的 Telegram User ID，只有此用户可以与Bot交互

# 文件路径配置
IMAGE_DOWNLOAD_PATH = _env_str("IMAGE_DOWNLOAD_PATH", "./downloads")  # Bot 下载和索引图片的文件夹
DB_PATH = _env_str("DB_PATH", "image_index.db")
LOG_FILE_PATH = _env_str("LOG_FILE_PATH", "bot.log")
MAX_IMAGES_IN_DOWNLOAD_FOLDER = _env_int("MAX_IMAGES_IN_DOWNLOAD_FOLDER", 300)

# OCR 配置
OCR_MODE = _env_str("OCR_MODE", "auto")  # auto | paddle | mac_shortcuts | none
OCR_SCHEDULED_TIME = _env_str("OCR_SCHEDULED_TIME", "04:00")  # 北京时间，运行时会转换为 UTC 调度
OCR_MAX_RETRIES = _env_int("OCR_MAX_RETRIES", 3)  # 同时用于 OCR 重试和图片处理失败重试
OCR_BATCH_SIZE = _env_int("OCR_BATCH_SIZE", 5)  # 单批上限，不影响定时任务持续处理直到队列清空

# Mac 快捷指令 OCR 配置
MAC_SHORTCUTS = _env_str("MAC_SHORTCUTS", "ocr-file")  # 非空且 OCR_MODE 为 auto/mac_shortcuts 时走 shortcuts OCR
# 开启后使用 `shortcuts run -o <file>` 读取结果，要求快捷指令以 Stop and Output 结束；
# 关闭时兼容旧的剪贴板轮询模式。
MAC_SHORTCUTS_OUTPUT_FILE = _env_bool("MAC_SHORTCUTS_OUTPUT_FILE", False)
MAC_SHORTCUTS_PARALLEL = _env_int("MAC_SHORTCUTS_PARALLEL", 2)  # 仅输出文件模式生效，建议 2-4
MAC_SHORTCUTS_TIMEOUT = _env_int("MAC_SHORTCUTS_TIMEOUT", 15)  # 输出文件模式的单张超时秒数

# Telegram 代理（留空时沿用 HTTP(S)_PROXY / ALL_PROXY 环境变量）
TELEGRAM_PROXY_URL = _env_str("TELEGRAM_PROXY_URL", "")

# 轮询看门狗：长时间收不到成功的长轮询响应时主动退出，由 launchd 等外部托管拉起
WATCHDOG_ENABLED = _env_bool("WATCHDOG_ENABLED", True)
WATCHDOG_CHECK_INTERVAL = _env_int("WATCHDOG_CHECK_INTERVAL", 30)  # 检查间隔（秒）
WATCHDOG_STALE_SECONDS = _env_int("WATCHDOG_STALE_SECONDS", 600)  # 超过多久没有成功轮询就退出
WATCHDOG_STARTUP_GRACE_SECONDS = _env_int("WATCHDOG_STARTUP_GRACE_SECONDS", 900)  # 启动期免检宽限

# OCR 后处理配置
OCR_POST_FILTER_PATTERNS = [
    r'^\s*$',                 # 空行或只有空白字符的行
    r'^[\d\s]+$',             # 只有数字和空白的行
    r'^[^\w一-鿿]+$', # 只有符号的行（不包含字母、数字、中文）
]

# 定时任务配置
SCHEDULER_MISFIRE_GRACE_TIME = 300
SCHEDULER_MAX_INSTANCES = 1
SCHEDULER_COALESCE = True

# 搜索配置
MAX_RESULTS = 5
FIND_PAGINATION_ENABLED = True
FIND_PAGE_SIZE = 9  # 运行时会限制在 1-9
RANDOM_DEFAULT_COUNT = 9

# 搜索结果合并配置
FIND_MERGE_PAGE_ENABLED = False  # 开启后每页图片合并为单张网格图（9 张即九宫格），翻页只需删 1 条消息
FIND_MERGE_CELL_SIZE = 512  # 合并图每个单元格的目标边长（像素），运行时会限制在 64-1024

# 语言配置
DEFAULT_LANGUAGE = "zh"
SUPPORTED_LANGUAGES = ("zh", "en")

# 失败记录配置
FAILED_OCR_DEFAULT_LIMIT = 5
