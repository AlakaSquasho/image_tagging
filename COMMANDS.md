# Bot Command Reference

[中文说明 / Chinese Version](./COMMANDS_zh.md)

## Command List

- `/find <keyword>`: search images by OCR text
- `reply to an image with /find`: search by image
- `/r [count]`: send random images
- `/ocr`: process pending OCR images
- `reply to an image with /ocr`: run OCR once for that image if it is pending or failed
- `reply to an image with /tag <text>`: set OCR text manually
- `reply to an image with /untag`: clear OCR text and reset it to pending
- `reply to an image with /link <message id or link>`: attach a message ID to an image without one
- `reply to an image with /getocr`: view the current OCR text of an image
- `/failed`: view failed OCR records
- `/status` or `/s`: show index, OCR queue, missing-link, and storage statistics
- `/help`: output the localized command reference in Markdown (`COMMANDS_zh.md` for Chinese, otherwise `COMMANDS.md`)
- `/language <zh|en>` or `/lang <zh|en>`: switch the bot output language between Chinese and English

## `/find`

Text search:

```text
/find keyword
/find --comprehensive keyword
/find --com keyword
/find --contains keyword
/find -5 keyword
/find -n=5 keyword
/find --max=10 keyword
```

Notes:

- Default mode: exact match
- `--comprehensive` / `--com`: full keyword + tokenized search
- `--contains`: search OCR text by substring match
- `-5`, `-n=5`, `--max=10`: limit the number of results
- When result merging is on (`FIND_MERGE_PAGE_ENABLED = True`), each page is sent as a single grid image with the summary and paging buttons in its caption

Image search:

```text
[reply to an image] /find
```

## `/r`

```text
/r
/r 10
```

- Uses the default count from `config.py` when no count is provided
- Results may be paginated when there are too many images
- When result merging is on (`FIND_MERGE_PAGE_ENABLED = True`), each page is sent as a single grid image so paging only deletes one message

## `/ocr`

```text
/ocr
[reply to an image] /ocr
```

- Without a reply: processes all pending OCR images and retryable failed images
- With an image reply: runs OCR once only for that image when its status is pending or failed; completed images are skipped
- When OCR is disabled (`OCR_MODE=none`), replies with a disabled notice and does not process the queue

## `/tag`

```text
[reply to an image] /tag OCR text content
```

- Manually sets the OCR text for an image
- Still available when OCR is disabled; manually set text is searchable with `/find`

## `/untag`

```text
[reply to an image] /untag
```

- Clears OCR text
- Resets the image status to pending
- When OCR is disabled the status is still reset to pending, but it will not be processed automatically

## `/link`

```text
[reply to an image] /link message_id_or_link
```

- Only works for images that do not already have a message ID

## `/getocr`

```text
[reply to an image] /getocr
```

- Shows the currently stored OCR text for the image

## `/failed`

```text
/failed
/failed -5
/failed -a
/failed -all
```

- Shows failed OCR records
- `-a` / `-all` shows all records

## `/status` and `/s`

```text
/status
/s
```

- Shows a summary panel of indexed images and OCR task state
- Daily task queue = pending images plus failed images that can still be retried (`ocr_fail_count < OCR_MAX_RETRIES`)
- Failed records are split into retryable and exhausted (retry limit reached, no longer retried)
- Missing links = indexed images without a `telegram_message_id`, which cannot be replied to by `/failed`
- Searchable text = indexed images with non-empty OCR text, i.e. the images text search can actually match
- Also reports the download folder image count against `MAX_IMAGES_IN_DOWNLOAD_FOLDER`, the archive folder count, and the scheduled task settings
- When OCR is disabled, only shows total images, OCR completed, searchable text, missing links, and storage statistics, with an OCR disabled marker
- `/s` is a short alias for `/status`

## `/help`

```text
/help
```

- Sends the command reference as Markdown
- Uses `COMMANDS_zh.md` when the current bot language is Chinese (`zh`)
- Falls back to `COMMANDS.md` for other languages or when no localized file exists

## `/language` and `/lang`

```text
/language
/language zh
/language en
/lang
/lang zh
/lang en
```

- Shows the current bot output language when used without arguments
- Supports `zh` and `en`
- `/lang` is a short alias for `/language`
