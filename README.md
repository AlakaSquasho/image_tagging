# Image Tagging

A Telegram bot for indexing, searching, and OCR-tagging images.

[中文说明 / Chinese README](./README_zh.md)

## Features

- Automatically indexes images sent to the bot
- Detects exact duplicates and visually similar images with MD5 and perceptual hash
- Searches images by OCR text
- Supports manual OCR text update and reset
- Supports scheduled OCR and retry for failed records
- Automatically archives images when the download folder grows too large

## Quick Start

### 1. Install dependencies

```bash
pip install -r requirements.txt       # core: indexing/search, no OCR
pip install -r requirements-ocr.txt   # optional: add PaddleOCR
```

### 2. Configure

Set at least these values, either in `.env` (loaded automatically) or in `config.py`:

```bash
BOT_TOKEN=your_bot_token
ALLOWED_USER_ID=123456789
OCR_SCHEDULED_TIME=04:00
OCR_MODE=auto   # auto | paddle | mac_shortcuts | none
```

`OCR_MODE=auto` uses Mac shortcuts on macOS when configured, otherwise PaddleOCR if installed, otherwise disables OCR. With OCR disabled the bot still indexes, searches by image, sends random images, archives, and searches manually tagged text.

For faster Mac shortcut OCR, make the shortcut end with **Stop and Output**, set `MAC_SHORTCUTS_OUTPUT_FILE=true`, and optionally raise `MAC_SHORTCUTS_PARALLEL` (default 2). Set `TELEGRAM_PROXY_URL` to pass an explicit proxy to Telegram requests; otherwise `HTTP(S)_PROXY` / `ALL_PROXY` is used.

### 3. Run

```bash
python telegram_bot.py
```

## Polling Watchdog and launchd (macOS)

The bot has an in-process watchdog that exits the process if long polling stops making progress (no successful `getUpdates`), so an external supervisor can restart it. It is enabled by default and can be tuned in `.env`:

```bash
WATCHDOG_ENABLED=true
WATCHDOG_CHECK_INTERVAL=30          # seconds between checks
WATCHDOG_STALE_SECONDS=600          # exit after this long without a successful poll
WATCHDOG_STARTUP_GRACE_SECONDS=900  # grace period before the first successful poll
```

To keep the bot running under macOS `launchd`, create `logs/`, copy the template `deploy/com.example.image-tagging-bot.plist`, replace `{{PYTHON_PATH}}` and `{{REPO_PATH}}`, and install it:

```bash
mkdir -p <repo>/logs
cp deploy/com.example.image-tagging-bot.plist ~/Library/LaunchAgents/com.example.image-tagging-bot.plist
# edit the placeholders in the copied plist first
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.example.image-tagging-bot.plist
```

launchd starts with a minimal environment, so keep `BOT_TOKEN`, `ALLOWED_USER_ID`, and any proxy settings in the repository's `.env` (or add them to `EnvironmentVariables` in the plist). Stop and unload with:

```bash
launchctl bootout gui/$(id -u)/com.example.image-tagging-bot
```

## Docker

Make sure `.env` is configured first, then build and run:

```bash
# default image with OCR support
docker build -t image_tagging:latest .
docker run -d --name image_tagging_bot \
  -v $(pwd)/downloads:/app/downloads \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/logs:/app/logs \
  image_tagging:latest

# lightweight image without OCR dependencies
docker build --build-arg WITH_OCR=false -t image_tagging:no-ocr .
```

Or use Docker Compose (`.env` is read automatically):

```bash
docker compose up -d
docker compose logs -f
docker compose down
```

Set `WITH_OCR=false` in `.env` to build the lightweight image through Compose.

## Common Commands

- `/find <keyword>`: search by OCR text
- `reply to an image with /find`: search by image
- `/r`: send random images
- `/ocr`: process pending OCR images (replies with a disabled notice when `OCR_MODE=none`)
- `reply to an image with /tag <text>`: set OCR text manually
- `reply to an image with /untag`: clear OCR text and reset it to pending
- `reply to an image with /link <message id or link>`: attach a message ID
- `/getocr`: view OCR text for an image
- `/failed`: view failed OCR records
- `/status` or `/s`: show index, OCR queue, and storage statistics
- `/help`: output the localized command reference in Markdown
- `/language <zh|en>` or `/lang <zh|en>`: switch the bot output language between Chinese and English

See `COMMANDS.md` for detailed command usage.

## Useful Checks

```bash
python -m py_compile telegram_bot.py image_searcher.py config.py i18n.py
docker compose logs -f
```

## Main Files

- `telegram_bot.py`: Telegram bot entrypoint and command handlers
- `image_searcher.py`: indexing, OCR, search, and archive logic
- `config.py`: runtime configuration
- `COMMANDS.md`: command reference

## Runtime Files

- `downloads/`
- `image_index.db`
- `bot.log`
