# Image Tagging

一个用于管理、检索和 OCR 标记图片的 Telegram Bot。

## 功能

- 自动索引上传到 Telegram 的图片
- 基于 MD5 和感知哈希进行重复/相似图片搜索
- 基于 OCR 文本进行搜索
- 支持手动补充、清除 OCR 文本
- 支持定时 OCR 和失败重试
- 图片数量过多时自动归档

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt       # 核心依赖：索引/搜索，不含 OCR
pip install -r requirements-ocr.txt   # 可选：安装 PaddleOCR
```

### 2. 配置

在 `.env`（会自动加载）或 `config.py` 中至少设置以下字段：

```bash
BOT_TOKEN=your_bot_token
ALLOWED_USER_ID=123456789
OCR_SCHEDULED_TIME=04:00
OCR_MODE=auto   # auto | paddle | mac_shortcuts | none
```

`OCR_MODE=auto` 在 macOS 且配置了快捷指令时使用 Mac 快捷指令，否则在已安装 PaddleOCR 时使用 PaddleOCR，都不满足时禁用 OCR。禁用后机器人仍可索引图片、以图搜图、随机发送图片、归档，并搜索手动标记的文本。

如需加快 Mac 快捷指令 OCR，请让快捷指令以 **Stop and Output** 结束，设置 `MAC_SHORTCUTS_OUTPUT_FILE=true`，并按需调高 `MAC_SHORTCUTS_PARALLEL`（默认 2）。设置 `TELEGRAM_PROXY_URL` 可显式指定 Telegram 代理；未设置时沿用 `HTTP(S)_PROXY` / `ALL_PROXY`。

### 3. 启动

```bash
python telegram_bot.py
```

## 轮询看门狗与 launchd 托管（macOS）

Bot 内置看门狗：如果长时间没有成功的 `getUpdates` 轮询，会主动退出进程，交由外部托管自动拉起。默认开启，可在 `.env` 中调整：

```bash
WATCHDOG_ENABLED=true
WATCHDOG_CHECK_INTERVAL=30          # 检查间隔（秒）
WATCHDOG_STALE_SECONDS=600          # 超过多久没有成功轮询就退出
WATCHDOG_STARTUP_GRACE_SECONDS=900  # 首次成功轮询前的启动宽限
```

如需使用 macOS `launchd` 托管，创建 `logs/`，复制模板 `deploy/com.example.image-tagging-bot.plist`，替换 `{{PYTHON_PATH}}` 和 `{{REPO_PATH}}` 后安装：

```bash
mkdir -p <repo>/logs
cp deploy/com.example.image-tagging-bot.plist ~/Library/LaunchAgents/com.example.image-tagging-bot.plist
# 先编辑复制后的 plist 占位符
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.example.image-tagging-bot.plist
```

launchd 启动环境极简，请把 `BOT_TOKEN`、`ALLOWED_USER_ID` 和代理配置保存在仓库的 `.env` 中（或写入 plist 的 `EnvironmentVariables`）。停止并卸载：

```bash
launchctl bootout gui/$(id -u)/com.example.image-tagging-bot
```

## Docker

先配置好 `.env`，再构建和启动：

```bash
# 默认镜像（包含 OCR 支持）
docker build -t image_tagging:latest .
docker run -d --name image_tagging_bot \
  -v $(pwd)/downloads:/app/downloads \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/logs:/app/logs \
  image_tagging:latest

# 轻量镜像（不安装 OCR 依赖）
docker build --build-arg WITH_OCR=false -t image_tagging:no-ocr .
```

或使用 Docker Compose（会自动读取 `.env`）：

```bash
docker compose up -d
docker compose logs -f
docker compose down
```

在 `.env` 中设置 `WITH_OCR=false` 即可通过 Compose 构建轻量镜像。

## 常用命令

- `/find 关键词`：按 OCR 文本搜索图片
- `回复图片 /find`：以图搜图
- `/r`：随机发送图片
- `/ocr`：处理待 OCR 图片（`OCR_MODE=none` 时回复禁用提示）
- `回复图片 /tag 文本`：手动设置 OCR 文本
- `回复图片 /untag`：清除 OCR 文本并重置为待处理
- `回复图片 /link 消息ID或链接`：补充消息 ID
- `/getocr`：查看图片 OCR 文本
- `/failed`：查看 OCR 失败记录
- `/status` 或 `/s`：查看索引、OCR 队列与存储的分类统计
- `/help`：以 Markdown 形式输出当前语言对应的命令说明
- `/language <zh|en>` 或 `/lang <zh|en>`：在中文和英文之间切换 bot 输出语言

详细命令说明见 `COMMANDS.md`。

## 常用检查命令

```bash
python -m py_compile telegram_bot.py image_searcher.py config.py i18n.py
docker compose logs -f
```

## 主要文件

- `telegram_bot.py`：Telegram Bot 入口与命令处理
- `image_searcher.py`：索引、OCR、搜索、归档逻辑
- `config.py`：运行配置
- `COMMANDS.md`：命令详细说明

## 运行时生成文件

- `downloads/`
- `image_index.db`
- `bot.log`
