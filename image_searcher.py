import os
import sqlite3
import hashlib
from typing import List, Dict, Optional, Tuple
import time
import logging
import re
import gc
import threading
import subprocess
import platform
import importlib.util
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed

from PIL import Image
import imagehash
import jieba
import opencc

# 配置与 OCR 后端选择
# 尝试导入配置
try:
    import config
    MAC_SHORTCUTS = getattr(config, 'MAC_SHORTCUTS', None)
    OCR_MODE = getattr(config, 'OCR_MODE', 'auto')
    OCR_POST_FILTER_PATTERNS = getattr(config, 'OCR_POST_FILTER_PATTERNS', [])
    MAC_SHORTCUTS_OUTPUT_FILE = bool(getattr(config, 'MAC_SHORTCUTS_OUTPUT_FILE', False))
    MAC_SHORTCUTS_PARALLEL = int(getattr(config, 'MAC_SHORTCUTS_PARALLEL', 2) or 1)
    MAC_SHORTCUTS_TIMEOUT = int(getattr(config, 'MAC_SHORTCUTS_TIMEOUT', 15) or 15)
except ImportError:
    MAC_SHORTCUTS = None
    OCR_MODE = 'auto'
    OCR_POST_FILTER_PATTERNS = []
    MAC_SHORTCUTS_OUTPUT_FILE = False
    MAC_SHORTCUTS_PARALLEL = 2
    MAC_SHORTCUTS_TIMEOUT = 15


_OCR_MODE_ALIASES = {
    'auto': 'auto',
    'paddle': 'paddle',
    'paddleocr': 'paddle',
    'mac': 'mac_shortcuts',
    'shortcuts': 'mac_shortcuts',
    'mac_shortcuts': 'mac_shortcuts',
    'none': 'none',
    'disabled': 'none',
    'off': 'none',
    'false': 'none',
    '0': 'none',
}


def _normalize_ocr_mode(value) -> str:
    if not isinstance(value, str):
        return 'auto'
    normalized = value.strip().lower().replace('-', '_')
    return _OCR_MODE_ALIASES.get(normalized, 'auto')


class ImageSimilaritySearcher:
    """图像相似性搜索器 - Bot专用版"""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._db_lock = threading.RLock()
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30.0)
        self.logger = logging.getLogger(__name__)
        self._fts_enabled = False
        # 快捷指令缺失时缓存失败状态，避免每张图片重复空转。
        self._shortcut_unavailable_reason: Optional[str] = None
        self._init_database()

        # OCR 引擎采用懒加载，只有真正执行 OCR 时才初始化。
        self._configured_ocr_mode = (OCR_MODE or 'auto').strip().lower().replace('-', '_')
        if self._configured_ocr_mode not in _OCR_MODE_ALIASES:
            self.logger.warning(f"Unknown OCR_MODE '{OCR_MODE}', falling back to auto.")
        self._configured_ocr_mode = _normalize_ocr_mode(OCR_MODE)
        self._ocr_mode = self._resolve_ocr_mode()
        self.ocr_engine = None
        self.logger.info(
            f"OCR mode: configured={self._configured_ocr_mode} resolved={self._ocr_mode}. "
            "ImageSimilaritySearcher initialized with lazy-loading OCR engine."
        )

        # 初始化中文分词能力，供综合文本搜索使用。
        try:
            jieba.initialize()
            self.logger.info("Jieba Chinese tokenizer initialized.")
        except Exception as e:
            self.logger.warning(f"Failed to initialize Jieba: {e}. Chinese text segmentation may not work optimally.")

        # 初始化简繁转换器，支持简繁体互查。
        try:
            self.cc_s2t = opencc.OpenCC('s2t')  # 简体转繁体
            self.cc_t2s = opencc.OpenCC('t2s')  # 繁体转简体
            self.logger.info("OpenCC simplified-traditional Chinese converters initialized.")
        except Exception as e:
            self.logger.warning(f"Failed to initialize OpenCC: {e}. Simplified-traditional conversion may not work.")

        # 已完成 OCR 的文本会常驻内存，提升 contains 搜索速度。
        self._ocr_cache = {}  # {file_path: ocr_text}
        self._cache_lock = threading.RLock()
        self._load_ocr_cache()
        self.logger.info(f"OCR text cache initialized with {len(self._ocr_cache)} entries.")

    @property
    def ocr_mode(self) -> str:
        return self._ocr_mode

    @property
    def ocr_enabled(self) -> bool:
        return self._ocr_mode != 'none'

    @staticmethod
    def _paddle_available() -> bool:
        try:
            return (
                importlib.util.find_spec('paddleocr') is not None
                and importlib.util.find_spec('paddle') is not None
            )
        except (ImportError, ValueError):
            return False

    def _resolve_ocr_mode(self) -> str:
        mac_available = bool(MAC_SHORTCUTS) and platform.system() == 'Darwin'

        if self._configured_ocr_mode == 'none':
            return 'none'
        if self._configured_ocr_mode == 'mac_shortcuts':
            if mac_available:
                return 'mac_shortcuts'
            self.logger.warning("OCR mode 'mac_shortcuts' requested but shortcuts are unavailable; OCR disabled.")
            return 'none'
        if self._configured_ocr_mode == 'paddle':
            if self._paddle_available():
                return 'paddle'
            self.logger.error("OCR mode 'paddle' requested but paddleocr/paddle are not installed; OCR disabled.")
            return 'none'

        if mac_available:
            return 'mac_shortcuts'
        if self._paddle_available():
            return 'paddle'
        return 'none'

    def _ensure_ocr_engine(self):
        """确保 OCR 引擎已加载（懒加载模式）"""
        if self._ocr_mode == 'mac_shortcuts':
            return
        if self._ocr_mode == 'none':
            raise RuntimeError("OCR is disabled")

        if self.ocr_engine is None:
            try:
                self.logger.info("Loading OCR engine on demand...")
                from paddleocr import PaddleOCR
                self.ocr_engine = PaddleOCR()
                self.logger.info("OCR engine loaded successfully")
            except Exception as e:
                self.logger.error(f"Failed to load OCR engine: {e}")
                raise

    def _use_mac_shortcuts(self) -> bool:
        """判断是否使用 Mac 快捷指令进行 OCR"""
        return self._ocr_mode == 'mac_shortcuts'
    
    def _load_ocr_cache(self):
        """从数据库加载所有已完成 OCR 文本到内存缓存。"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "SELECT file_path, ocr_text FROM image_features WHERE ocr_status = 'completed' AND ocr_text IS NOT NULL AND ocr_text != ''"
                )
                with self._cache_lock:
                    self._ocr_cache = {row[0]: row[1] for row in cursor.fetchall()}
                self.logger.info(f"Loaded {len(self._ocr_cache)} OCR texts into cache")
            except Exception as e:
                self.logger.error(f"Failed to load OCR cache: {e}")
                self._ocr_cache = {}

    def _update_ocr_cache(self, file_path: str, ocr_text: str):
        """更新内存缓存中的OCR文本"""
        with self._cache_lock:
            if ocr_text and ocr_text.strip():
                self._ocr_cache[file_path] = ocr_text
            elif file_path in self._ocr_cache:
                del self._ocr_cache[file_path]
    
    def _remove_from_ocr_cache(self, file_path: str):
        """从内存缓存中移除OCR文本"""
        with self._cache_lock:
            if file_path in self._ocr_cache:
                del self._ocr_cache[file_path]
    
    def _get_clipboard_content(self) -> str:
        """
        获取 Mac 剪切板内容
        
        Returns:
            剪切板内容字符串
        """
        try:
            result = subprocess.run(
                ['pbpaste'],
                capture_output=True,
                text=True,
                timeout=5
            )
            return result.stdout
        except Exception as e:
            self.logger.warning(f"Failed to get clipboard content: {e}")
            return ""
    
    def _post_process_ocr_text(self, text_lines: List[str]) -> List[str]:
        """
        OCR 后处理：去重、过滤空行，以及仅数字或仅符号等噪声行。
        """
        if not text_lines:
            return []

        compiled_patterns = [re.compile(pattern) for pattern in OCR_POST_FILTER_PATTERNS]
        seen = set()
        result = []

        for line in text_lines:
            line = line.strip()
            if not line:
                continue
            if line in seen:
                continue

            should_filter = False
            for pattern in compiled_patterns:
                if pattern.match(line):
                    should_filter = True
                    break

            if should_filter:
                continue

            seen.add(line)
            result.append(line)

        return result

    @staticmethod
    def _is_missing_shortcut_error(stderr: str) -> bool:
        text = (stderr or '').lower()
        if any(marker in text for marker in (
            'could not find', 'shortcut not found', 'no shortcut', 'does not exist',
        )):
            return True
        return 'shortcut' in text and 'not found' in text

    def _mark_shortcut_unavailable(self, reason: str) -> None:
        """记录快捷指令不可用，后续图片直接快速失败。"""
        if not self._shortcut_unavailable_reason:
            self._shortcut_unavailable_reason = reason
            self.logger.error(f"Mac shortcut OCR disabled for this run: {reason}")

    def _run_shortcut(self, abs_path: str, timeout: int, output_path: Optional[str] = None):
        command = ['shortcuts', 'run', MAC_SHORTCUTS, '-i', abs_path]
        if output_path:
            command += ['-o', output_path]
        self.logger.info(
            f"Running Mac shortcut '{MAC_SHORTCUTS}' for {abs_path}"
            + (" (output file mode)" if output_path else " (clipboard mode)")
        )
        return subprocess.run(command, capture_output=True, text=True, timeout=timeout)

    def _finalize_mac_shortcut_output(self, raw_text: str, abs_path: str, source: str) -> str:
        text_lines = raw_text.split('\n')
        processed_lines = self._post_process_ocr_text(text_lines)
        result_text = ' '.join(processed_lines)
        cleaned_text = self._clean_text(result_text)
        self.logger.info(
            f"Mac shortcuts OCR completed ({source}) for {abs_path}: {len(cleaned_text)} chars"
        )
        return cleaned_text

    def _extract_text_mac_shortcuts(self, image_path: str, timeout: int = 3) -> str:
        """
        使用 Mac 快捷指令进行 OCR 识别。

        默认可通过 MAC_SHORTCUTS_OUTPUT_FILE 切到 "Stop and Output" 模式，
        用 `shortcuts run -o <file>` 取结果，避免全局剪贴板依赖并允许并行。
        """
        if self._shortcut_unavailable_reason:
            self.logger.debug(f"Skipping Mac shortcut OCR: {self._shortcut_unavailable_reason}")
            return ""

        if not os.path.exists(image_path):
            self.logger.error(f"Image file not found: {image_path}")
            return ""

        abs_path = os.path.abspath(image_path)
        if MAC_SHORTCUTS_OUTPUT_FILE:
            return self._extract_text_mac_shortcuts_output_file(
                abs_path, max(timeout, MAC_SHORTCUTS_TIMEOUT)
            )
        return self._extract_text_mac_shortcuts_clipboard(abs_path, timeout)

    def _extract_text_mac_shortcuts_output_file(self, abs_path: str, timeout: int) -> str:
        """通过快捷指令输出文件获取 OCR 结果（需要快捷指令以 Stop and Output 结束）。"""
        output_path = None
        try:
            fd, output_path = tempfile.mkstemp(prefix='ocr_shortcut_', suffix='.txt')
            os.close(fd)

            result = self._run_shortcut(abs_path, timeout, output_path=output_path)
            if result.returncode != 0:
                stderr = (result.stderr or '').strip()
                if self._is_missing_shortcut_error(stderr):
                    self._mark_shortcut_unavailable(f"shortcut '{MAC_SHORTCUTS}' not found: {stderr}")
                else:
                    self.logger.error(
                        f"Mac shortcut failed (exit {result.returncode}) for {abs_path}: {stderr}"
                    )
                return ""

            try:
                with open(output_path, 'r', encoding='utf-8', errors='replace') as output_file:
                    raw_text = output_file.read()
            except OSError as e:
                self.logger.error(f"Failed to read shortcut output for {abs_path}: {e}")
                return ""

            if not raw_text.strip():
                self.logger.warning(
                    f"Mac shortcut produced no output for {abs_path}; "
                    "ensure the shortcut ends with 'Stop and Output'."
                )
                return ""
            return self._finalize_mac_shortcut_output(raw_text, abs_path, "output file")

        except subprocess.TimeoutExpired:
            self.logger.error(f"Mac shortcut execution timeout ({timeout}s) for {abs_path}")
            return ""
        except FileNotFoundError:
            self._mark_shortcut_unavailable("'shortcuts' command not found; make sure running on macOS.")
            return ""
        except Exception as e:
            self.logger.error(f"Mac shortcuts OCR failed for {abs_path}: {e}")
            return ""
        finally:
            if output_path and os.path.exists(output_path):
                try:
                    os.remove(output_path)
                except OSError:
                    pass

    def _extract_text_mac_shortcuts_clipboard(self, abs_path: str, timeout: int) -> str:
        """通过剪贴板轮询获取快捷指令 OCR 结果（兼容旧快捷指令）。"""
        old_clipboard = self._get_clipboard_content()

        try:
            result = self._run_shortcut(abs_path, timeout)
            if result.returncode != 0:
                stderr = (result.stderr or '').strip()
                if self._is_missing_shortcut_error(stderr):
                    self._mark_shortcut_unavailable(f"shortcut '{MAC_SHORTCUTS}' not found: {stderr}")
                    return ""
                self.logger.warning(
                    f"Mac shortcut exited with {result.returncode} for {abs_path}: {stderr}"
                )

            start_time = time.time()
            poll_interval = 0.3

            # 快捷指令将结果写入剪贴板，这里轮询等待内容变化。
            while time.time() - start_time < timeout:
                current_clipboard = self._get_clipboard_content()
                if current_clipboard != old_clipboard:
                    return self._finalize_mac_shortcut_output(current_clipboard, abs_path, "clipboard")
                time.sleep(poll_interval)

            self.logger.warning(f"Mac shortcuts OCR timeout for {abs_path}")
            return ""

        except subprocess.TimeoutExpired:
            self.logger.error(f"Mac shortcut execution timeout ({timeout}s) for {abs_path}")
            return ""
        except FileNotFoundError:
            self._mark_shortcut_unavailable("'shortcuts' command not found; make sure running on macOS.")
            return ""
        except Exception as e:
            self.logger.error(f"Mac shortcuts OCR failed for {abs_path}: {e}")
            return ""

    def _clean_text(self, text: str) -> str:
        """
        清理和规范化文本，移除噪声字符。
        用于OCR结果的标准化处理，提高搜索准确性。
        """
        if not text or not isinstance(text, str):
            return ""
        
        text = re.sub(r'[\r\n\t]+', ' ', text)
        
        text = re.sub(r'\s+', ' ', text.strip())
        
        text = re.sub(r'[^\u4e00-\u9fff\w\s]', '', text)
        
        text = re.sub(r'\s+', ' ', text.strip())
        
        return text
    
    # OCR 文本标准化与数据库初始化
    def _normalize_query_text(self, text: str) -> str:
        """
        规范化查询文本，确保与数据库中的清理后文本格式一致。
        """
        return self._clean_text(text)

    def _init_database(self):
        """初始化数据库结构与搜索相关索引。"""
        cursor = self.conn.cursor()

        # 主表：保存图片路径、哈希、OCR 文本与 Telegram 关联信息。
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS image_features (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_path TEXT UNIQUE NOT NULL,
                file_hash TEXT,
                phash TEXT,
                ocr_text TEXT,
                telegram_message_id TEXT,
                updated_time REAL,
                ocr_status TEXT DEFAULT 'pending',
                ocr_fail_count INTEGER DEFAULT 0
            )
        ''')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_file_hash ON image_features(file_hash)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_phash ON image_features(phash)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_ocr_status ON image_features(ocr_status)')

        # 用户偏好表：目前用于保存语言设置。
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS user_preferences (
                user_id INTEGER PRIMARY KEY,
                language TEXT NOT NULL,
                updated_time REAL NOT NULL
            )
        ''')

        # FTS5 trigram 索引：支持子串 MATCH，避免 LIKE 全表扫描。
        self._fts_enabled = self._init_fts_index(cursor)
        self.conn.commit()
        self.logger.info("Database initialized successfully.")

    def _init_fts_index(self, cursor) -> bool:
        """创建或迁移 trigram 分词器的 FTS5 索引；不可用时返回 False。"""
        trigram_enabled = False
        try:
            cursor.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'image_text_search'"
            )
            row = cursor.fetchone()
            current_sql = (row[0] or '').lower() if row else ''

            if row and 'trigram' not in current_sql:
                # 旧表使用默认分词器，无法做子串匹配，需要重建并回填。
                cursor.execute('DROP TABLE IF EXISTS image_text_search')
                row = None

            if row is None:
                try:
                    cursor.execute(
                        'CREATE VIRTUAL TABLE image_text_search USING fts5('
                        'file_path, ocr_text, content="image_features", '
                        'content_rowid="id", tokenize="trigram")'
                    )
                    cursor.execute("INSERT INTO image_text_search(image_text_search) VALUES('rebuild')")
                    trigram_enabled = True
                except sqlite3.Error as e:
                    # 老版本 SQLite 可能不支持 trigram；退回默认分词器保证触发器可用。
                    self.logger.warning(
                        f"FTS5 trigram unavailable ({e}); using default tokenizer and LIKE search."
                    )
                    cursor.execute('DROP TABLE IF EXISTS image_text_search')
                    cursor.execute(
                        'CREATE VIRTUAL TABLE image_text_search USING fts5('
                        'file_path, ocr_text, content="image_features", content_rowid="id")'
                    )
                    cursor.execute("INSERT INTO image_text_search(image_text_search) VALUES('rebuild')")
            else:
                trigram_enabled = True

            cursor.executescript('''
                CREATE TRIGGER IF NOT EXISTS image_features_ai AFTER INSERT ON image_features BEGIN
                  INSERT INTO image_text_search(rowid, file_path, ocr_text)
                  VALUES (new.id, new.file_path, new.ocr_text);
                END;
                CREATE TRIGGER IF NOT EXISTS image_features_ad AFTER DELETE ON image_features BEGIN
                  INSERT INTO image_text_search(image_text_search, rowid, file_path, ocr_text)
                  VALUES('delete', old.id, old.file_path, old.ocr_text);
                END;
                CREATE TRIGGER IF NOT EXISTS image_features_au AFTER UPDATE ON image_features BEGIN
                  INSERT INTO image_text_search(image_text_search, rowid, file_path, ocr_text)
                  VALUES('delete', old.id, old.file_path, old.ocr_text);
                  INSERT INTO image_text_search(rowid, file_path, ocr_text)
                  VALUES (new.id, new.file_path, new.ocr_text);
                END;
            ''')
            if trigram_enabled:
                self.logger.info("FTS5 trigram index is available for OCR text search.")
            return trigram_enabled
        except sqlite3.Error as e:
            # 连 FTS5 都不可用时移除触发器，避免后续 INSERT 因缺少 FTS 表而失败。
            self.logger.warning(f"FTS5 index unavailable ({e}); text search will fall back to LIKE.")
            try:
                cursor.executescript('''
                    DROP TRIGGER IF EXISTS image_features_ai;
                    DROP TRIGGER IF EXISTS image_features_ad;
                    DROP TRIGGER IF EXISTS image_features_au;
                ''')
                self.conn.commit()
            except sqlite3.Error:
                pass
            return False

    # 用户偏好
    def get_user_language(self, user_id: int) -> Optional[str]:
        with self._db_lock:
            cursor = self.conn.cursor()
            cursor.execute(
                "SELECT language FROM user_preferences WHERE user_id = ?",
                (user_id,),
            )
            row = cursor.fetchone()
            return row[0] if row else None

    def set_user_language(self, user_id: int, language: str) -> None:
        with self._db_lock:
            cursor = self.conn.cursor()
            cursor.execute(
                '''
                INSERT INTO user_preferences (user_id, language, updated_time)
                VALUES (?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    language = excluded.language,
                    updated_time = excluded.updated_time
                ''',
                (user_id, language, time.time()),
            )
            self.conn.commit()

    def _get_file_hash(self, file_path: str) -> str:
        """计算文件的 MD5 哈希值。"""
        hash_md5 = hashlib.md5()
        try:
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except IOError as e:
            self.logger.error(f"Failed to read file {file_path} for hashing: {e}")
            raise

    def _extract_text_from_image(self, image_path: str) -> str:
        """从图片中提取文本，并按配置选择 OCR 后端。"""
        if not self.ocr_enabled:
            self.logger.warning("OCR is disabled; skipping text extraction.")
            return ""

        if self._use_mac_shortcuts():
            return self._extract_text_mac_shortcuts(image_path)

        self._ensure_ocr_engine()

        if self.ocr_engine is None:
            self.logger.error(f"OCR engine failed to load")
            return ""

        result = None
        texts = []

        try:
            result = self.ocr_engine.ocr(image_path)

            if not result or not result[0]:
                return ""

            for line in result:
                # PaddleOCR 可能返回 dict 结构，也可能返回嵌套 list 结构。
                if isinstance(line, dict):
                    rec_texts = line.get('rec_texts', [])
                    rec_scores = line.get('rec_scores', [])

                    for text, score in zip(rec_texts, rec_scores):
                        try:
                            score_float = float(score) if isinstance(score, str) else score
                        except (ValueError, TypeError):
                            score_float = 0.0

                        if text and text.strip() and score_float > 0.6:
                            texts.append(text.strip())
                elif isinstance(line, list):
                    for subline in line:
                        if isinstance(subline, list):
                            for word_info in subline:
                                if isinstance(word_info, (list, tuple)) and len(word_info) >= 2:
                                    text = word_info[1][0]
                                    score = word_info[1][1]
                                    if score > 0.6:
                                        texts.append(text)

            raw_text = ' '.join(texts)
            cleaned_text = self._clean_text(raw_text)
            return cleaned_text
        except Exception as e:
            self.logger.error(f"OCR failed for {image_path}: {e}")
            return ""
        finally:
            del result
            del texts
            gc.collect()

    def _tokenize_text(self, text: str) -> List[str]:
        """
        使用 jieba 对中文文本进行分词，同时保留英文单词。
        返回分词后的关键词列表，并去除长度过短的词汇。
        """
        try:
            if not text or not isinstance(text, str):
                return []

            tokens = jieba.cut(text.strip())
            keywords = [token for token in tokens if len(token.strip()) >= 2 and token.strip()]
            return keywords
        except Exception as e:
            self.logger.warning(f"Tokenization failed: {e}, returning empty list")
            return []

    def _get_all_variants(self, keywords: List[str]) -> List[str]:
        """
        获取关键词的所有变体（简体和繁体）。
        如果输入是简体，生成繁体版本；如果是繁体，生成简体版本。
        同时保留原文本，实现双向搜索。
        
        例：输入 ['搜索', '文本'] 会返回 ['搜索', '文本', '搜索', '文本']
        """
        if not hasattr(self, 'cc_s2t') or not hasattr(self, 'cc_t2s'):
            return keywords
        
        try:
            all_variants = []
            for keyword in keywords:
                all_variants.append(keyword)
                try:
                    simplified = self.cc_t2s.convert(keyword)
                    traditional = self.cc_s2t.convert(keyword)

                    if traditional != keyword and traditional not in all_variants:
                        all_variants.append(traditional)
                    if simplified != keyword and simplified not in all_variants:
                        all_variants.append(simplified)
                except Exception as e:
                    self.logger.debug(f"Failed to convert '{keyword}': {e}")
            
            return all_variants
        except Exception as e:
            self.logger.warning(f"Failed to get variants: {e}, returning original keywords")
            return keywords

    def _extract_features(self, image_path: str, ocr_needed: bool = False) -> Optional[Dict]:
        """
        从图片中提取文件哈希、感知哈希和（可选）OCR文本。
        """
        img = None
        try:
            img = Image.open(image_path)
            features = {
                'file_hash': self._get_file_hash(image_path),
                'phash': str(imagehash.phash(img)),
                'ocr_text': ""
            }
            if ocr_needed:
                features['ocr_text'] = self._extract_text_from_image(image_path)
            return features
        except FileNotFoundError:
            self.logger.error(f"Image file not found for feature extraction: {image_path}")
            return None
        except Exception as e:
            self.logger.error(f"Feature extraction failed for {image_path}: {e}")
            return None
        finally:
            if img is not None:
                try:
                    img.close()
                except Exception as e:
                    self.logger.debug(f"Failed to close image: {e}")

    # 图片索引与 OCR 状态管理
    def add_image_to_index(self, file_path: str, telegram_message_id: str) -> bool:
        """
        添加单个文件的索引，包含Telegram消息ID。
        仅计算哈希和感知哈希，OCR标记为pending状态，留待后续定时处理。
        成功返回True，失败返回False。
        """
        features = self._extract_features(file_path, ocr_needed=False)
        if not features:
            return False
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "INSERT OR REPLACE INTO image_features (file_path, file_hash, phash, ocr_text, telegram_message_id, updated_time, ocr_status, ocr_fail_count) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (file_path, features['file_hash'], features['phash'], "", telegram_message_id, time.time(), 'pending', 0)
                )
                self.conn.commit()
                self.logger.info(f"Indexed image: {file_path} with telegram_message_id: '{telegram_message_id}'. OCR status: pending")
                return True
            except sqlite3.IntegrityError as e:
                self.logger.error(f"Integrity error when adding image {file_path}: {e}")
                self.conn.rollback()
                return False
            except Exception as e:
                self.logger.error(f"Failed to add image {file_path} to index: {e}")
                self.conn.rollback()
                return False

    def process_ocr_pending_images(self, batch_size: int = 10, max_retries: int = 3) -> Dict[str, int]:
        """
        处理所有 OCR 状态为 pending 或可重试 failed 的图片。
        batch_size: 单次处理的最大图片数量
        max_retries: 最大重试次数（超过此次数的失败图片将被跳过）
        返回处理统计信息：{'processed': 5, 'succeeded': 4, 'failed': 1, 'skipped': 0}
        """
        stats = {'processed': 0, 'succeeded': 0, 'failed': 0, 'skipped': 0}

        if not self.ocr_enabled:
            self.logger.warning("OCR is disabled; skipping pending OCR batch.")
            return stats

        if self._use_mac_shortcuts() and self._shortcut_unavailable_reason:
            # 快捷指令缺失时不要逐张标记失败，保持 pending 等下次启动重试。
            self.logger.warning(
                f"Skipping pending OCR batch: {self._shortcut_unavailable_reason}"
            )
            return stats

        try:
            with self._db_lock:
                cursor = self.conn.cursor()
                cursor.execute('''
                    SELECT id, file_path FROM image_features
                    WHERE (ocr_status = 'pending' OR (ocr_status = 'failed' AND ocr_fail_count < ?))
                    LIMIT ?
                ''', (max_retries, batch_size))

                pending_images = cursor.fetchall()
                cursor.close()

            if not pending_images:
                self.logger.info("No pending images for OCR processing.")
                return stats

            self.logger.info(f"Processing {len(pending_images)} images for OCR...")
            if not self._use_mac_shortcuts():
                self._ensure_ocr_engine()

            parallel_workers = 1
            if self._use_mac_shortcuts() and MAC_SHORTCUTS_OUTPUT_FILE:
                # 输出文件模式没有共享剪贴板，可以安全并行调用快捷指令。
                parallel_workers = max(1, min(MAC_SHORTCUTS_PARALLEL, len(pending_images)))

            if parallel_workers > 1:
                self.logger.info(f"Running Mac shortcut OCR with {parallel_workers} parallel workers.")
                with ThreadPoolExecutor(max_workers=parallel_workers, thread_name_prefix='ocr_shortcut') as executor:
                    future_to_image = {
                        executor.submit(self._process_ocr_record_once, img_id, file_path): (img_id, file_path)
                        for img_id, file_path in pending_images
                    }
                    for future in as_completed(future_to_image):
                        img_id, file_path = future_to_image[future]
                        try:
                            image_stats = future.result()
                        except Exception as e:
                            self.logger.error(f"OCR worker failed for {file_path} (id: {img_id}): {e}")
                            image_stats = {'processed': 1, 'succeeded': 0, 'failed': 1, 'skipped': 0}
                        for key in stats:
                            stats[key] += image_stats.get(key, 0)
            else:
                for img_id, file_path in pending_images:
                    image_stats = self._process_ocr_record_once(img_id, file_path)
                    for key in stats:
                        stats[key] += image_stats[key]

            return stats

        except Exception as e:
            self.logger.error(f"Error during batch OCR processing: {e}", exc_info=True)
            return stats
        finally:
            self.cleanup_ocr_resources()
            gc.collect()

    def process_ocr_image_by_hash(self, file_hash: str) -> Dict[str, int]:
        """
        对指定文件哈希对应的图片执行一次 OCR。
        仅处理 pending 或 failed 状态；completed/success 状态不会重复 OCR。
        """
        stats = {'processed': 0, 'succeeded': 0, 'failed': 0, 'skipped': 0, 'not_found': 0, 'already_completed': 0, 'not_retryable': 0}
        if not file_hash:
            stats['not_found'] = 1
            return stats

        if not self.ocr_enabled:
            self.logger.warning("OCR is disabled; skipping single-image OCR.")
            return stats

        if self._use_mac_shortcuts() and self._shortcut_unavailable_reason:
            self.logger.warning(
                f"Skipping single-image OCR: {self._shortcut_unavailable_reason}"
            )
            return stats

        try:
            with self._db_lock:
                cursor = self.conn.cursor()
                cursor.execute(
                    "SELECT id, file_path, ocr_status FROM image_features WHERE file_hash = ?",
                    (file_hash,)
                )
                result = cursor.fetchone()
                cursor.close()

            if not result:
                self.logger.warning(f"No image found with file_hash for single OCR: {file_hash}")
                stats['not_found'] = 1
                return stats

            img_id, file_path, ocr_status = result
            if ocr_status in ('completed', 'success'):
                stats['already_completed'] = 1
                return stats
            if ocr_status not in ('pending', 'failed'):
                stats['not_retryable'] = 1
                return stats

            self.logger.info(f"Processing single OCR for {file_path} (status: {ocr_status})...")
            if not self._use_mac_shortcuts():
                self._ensure_ocr_engine()

            image_stats = self._process_ocr_record_once(img_id, file_path)
            for key in ('processed', 'succeeded', 'failed', 'skipped'):
                stats[key] += image_stats[key]
            return stats
        except Exception as e:
            self.logger.error(f"Error during single image OCR processing for hash {file_hash}: {e}", exc_info=True)
            stats['failed'] += 1
            return stats
        finally:
            self.cleanup_ocr_resources()
            gc.collect()

    def _process_ocr_record_once(self, img_id: int, file_path: str) -> Dict[str, int]:
        """对单条数据库记录执行一次 OCR，并返回处理统计。"""
        stats = {'processed': 0, 'succeeded': 0, 'failed': 0, 'skipped': 0}

        if not os.path.exists(file_path):
            self.logger.warning(f"Image file not found: {file_path}. Marking as skipped.")
            self._mark_ocr_skipped(img_id)
            stats['skipped'] += 1
            return stats

        stats['processed'] += 1
        try:
            file_size = os.path.getsize(file_path)
            if file_size == 0:
                self.logger.warning(f"Image file is empty: {file_path}. Marking as skipped.")
                self._mark_ocr_skipped(img_id)
                stats['skipped'] += 1
                return stats

            # 已有人工修正或历史有效 OCR 时，避免空结果覆盖已有文本。
            db_ocr_text = self._get_ocr_text_by_id(img_id)
            self.logger.debug(f"Processing OCR for {file_path} (id: {img_id})...")
            ocr_text = self._extract_text_from_image(file_path)

            if ocr_text and not db_ocr_text:
                self._update_ocr_result(img_id, ocr_text, 'completed', 0)
                stats['succeeded'] += 1
                self.logger.info(f"Successfully processed OCR for {file_path}")
            elif db_ocr_text:
                # Empty reruns should not overwrite previously usable OCR text.
                self._update_ocr_result(img_id, db_ocr_text, 'completed', 0)
                stats['skipped'] += 1
                self.logger.info(f"Skipped OCR for {file_path}: keeping existing text ({len(db_ocr_text)} chars)")
            else:
                self._increment_ocr_fail_count(img_id)
                stats['failed'] += 1
                self.logger.warning(f"OCR result empty for {file_path}, marked as failed")
        except Exception as e:
            self.logger.error(f"OCR failed for {file_path}: {e}", exc_info=True)
            self._increment_ocr_fail_count(img_id)
            stats['failed'] += 1

        return stats

    def _get_ocr_text_by_id(self, img_id: int) -> Optional[str]:
        """通过 ID 获取图片的 OCR 文本"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute("SELECT ocr_text FROM image_features WHERE id = ?", (img_id,))
                result = cursor.fetchone()
                if result and result[0]:
                    return result[0]
                return None
            except Exception as e:
                self.logger.error(f"Failed to get OCR text for id {img_id}: {e}")
                return None

    def _update_ocr_result(self, img_id: int, ocr_text: str, status: str, fail_count: int):
        """更新OCR结果并同步更新内存缓存"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute("SELECT file_path FROM image_features WHERE id = ?", (img_id,))
                result = cursor.fetchone()
                file_path = result[0] if result else None

                cursor.execute(
                    "UPDATE image_features SET ocr_text = ?, ocr_status = ?, ocr_fail_count = ? WHERE id = ?",
                    (ocr_text, status, fail_count, img_id)
                )
                self.conn.commit()

                if file_path and status == 'completed':
                    self._update_ocr_cache(file_path, ocr_text)
                    
            except Exception as e:
                self.logger.error(f"Failed to update OCR result for image id {img_id}: {e}")
                self.conn.rollback()

    def _increment_ocr_fail_count(self, img_id: int):
        """增加OCR失败次数"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "UPDATE image_features SET ocr_status = 'failed', ocr_fail_count = ocr_fail_count + 1 WHERE id = ?",
                    (img_id,)
                )
                self.conn.commit()
            except Exception as e:
                self.logger.error(f"Failed to increment OCR fail count for image id {img_id}: {e}")
                self.conn.rollback()

    def _mark_ocr_skipped(self, img_id: int):
        """标记OCR为已跳过（文件不存在）"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "UPDATE image_features SET ocr_status = 'skipped' WHERE id = ?",
                    (img_id,)
                )
                self.conn.commit()
            except Exception as e:
                self.logger.error(f"Failed to mark image as skipped for id {img_id}: {e}")
                self.conn.rollback()

    def get_pending_ocr_count(self, max_retries: int = 3) -> int:
        """
        获取待处理的OCR图片数量（包括pending和可重试的failed）
        
        Args:
            max_retries: 最大重试次数，与 process_ocr_pending_images 保持一致
        """
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute('''
                    SELECT COUNT(*) FROM image_features
                    WHERE (ocr_status = 'pending' OR (ocr_status = 'failed' AND ocr_fail_count < ?))
                ''', (max_retries,))
                count = cursor.fetchone()[0]
                return count
            except Exception as e:
                self.logger.error(f"Failed to get pending OCR count: {e}")
                return 0

    def get_failed_ocr_count(self) -> int:
        """获取OCR失败的图片数量"""
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute("SELECT COUNT(*) FROM image_features WHERE ocr_status = 'failed'")
                count = cursor.fetchone()[0]
                return count
            except Exception as e:
                self.logger.error(f"Failed to get failed OCR count: {e}")
                return 0

    def get_statistics(self, max_retries: int = 3) -> Dict[str, int]:
        """
        汇总索引与 OCR 状态的分类计数，供 /status 展示。

        queue 与 get_pending_ocr_count 的定义保持一致（pending + 可重试 failed）。
        """
        empty_stats = {
            'total': 0,
            'completed': 0,
            'pending': 0,
            'queue': 0,
            'failed': 0,
            'retryable_failed': 0,
            'exhausted_failed': 0,
            'skipped': 0,
            'missing_link': 0,
            'searchable': 0,
        }
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute('''
                    SELECT
                        COUNT(*),
                        SUM(CASE WHEN ocr_status = 'completed' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_status = 'pending' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_status = 'pending' OR (ocr_status = 'failed' AND ocr_fail_count < ?) THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_status = 'failed' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_status = 'failed' AND ocr_fail_count < ? THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_status = 'skipped' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN telegram_message_id IS NULL OR telegram_message_id = '' THEN 1 ELSE 0 END),
                        SUM(CASE WHEN ocr_text IS NOT NULL AND ocr_text != '' THEN 1 ELSE 0 END)
                    FROM image_features
                ''', (max_retries, max_retries))
                row = cursor.fetchone()
                total, completed, pending, queue, failed, retryable_failed, skipped, missing_link, searchable = [value or 0 for value in row]
                return {
                    'total': total,
                    'completed': completed,
                    'pending': pending,
                    'queue': queue,
                    'failed': failed,
                    'retryable_failed': retryable_failed,
                    'exhausted_failed': failed - retryable_failed,
                    'skipped': skipped,
                    'missing_link': missing_link,
                    'searchable': searchable,
                }
            except Exception as e:
                self.logger.error(f"Failed to get statistics: {e}")
                return empty_stats

    def get_random_images(self, limit: int) -> List[Dict]:
        """
        随机获取已索引图片记录。

        Args:
            limit: 返回的最大记录数

        Returns:
            与搜索结果兼容的字典列表
        """
        if limit <= 0:
            return []

        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute('''
                    SELECT file_path, telegram_message_id, file_hash, updated_time, ocr_text
                    FROM image_features
                    WHERE file_path IS NOT NULL AND file_path != ''
                    ORDER BY RANDOM()
                    LIMIT ?
                ''', (limit,))

                results = []
                for row in cursor.fetchall():
                    results.append({
                        'path': row[0],
                        'telegram_message_id': row[1],
                        'file_hash': row[2],
                        'updated_time': row[3],
                        'ocr_text': row[4],
                        'search_method': 'RANDOM'
                    })
                self.logger.info(f"Random image query requested {limit}, returned {len(results)} results")
                return results
            except Exception as e:
                self.logger.error(f"Failed to get random images: {e}")
                return []

    def get_failed_ocr_records(self, limit: Optional[int] = None) -> List[Dict]:
        """
        获取OCR失败的记录列表
        
        Args:
            limit: 返回的最大记录数，None 表示返回所有记录
        
        Returns:
            包含失败记录信息的字典列表，每个字典包含:
            - id: 数据库ID
            - file_path: 文件路径
            - telegram_message_id: Telegram消息ID（可能为空）
            - ocr_fail_count: 失败次数
            - updated_time: 更新时间
        """
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                if limit is not None:
                    cursor.execute('''
                        SELECT id, file_path, telegram_message_id, ocr_fail_count, updated_time
                        FROM image_features 
                        WHERE ocr_status = 'failed'
                        ORDER BY updated_time DESC
                        LIMIT ?
                    ''', (limit,))
                else:
                    cursor.execute('''
                        SELECT id, file_path, telegram_message_id, ocr_fail_count, updated_time
                        FROM image_features 
                        WHERE ocr_status = 'failed'
                        ORDER BY updated_time DESC
                    ''')
                
                results = []
                for row in cursor.fetchall():
                    results.append({
                        'id': row[0],
                        'file_path': row[1],
                        'telegram_message_id': row[2],
                        'ocr_fail_count': row[3],
                        'updated_time': row[4]
                    })
                return results
            except Exception as e:
                self.logger.error(f"Failed to get failed OCR records: {e}")
                return []

    def set_manual_ocr_result(self, telegram_message_id: str, ocr_text: str) -> bool:
        """
        手动设置指定消息ID的图片的OCR结果。
        将OCR文本设置为指定内容，状态修改为'processed'，失败计数重置为0。
        
        Args:
            telegram_message_id: Telegram消息ID
            ocr_text: 要设置的OCR文本内容
            
        Returns:
            bool: 成功返回True，失败返回False
        """
        if not telegram_message_id or not isinstance(ocr_text, str):
            self.logger.warning("Invalid parameters for set_manual_ocr_result")
            return False
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                # 查找对应的图片记录
                cursor.execute(
                    "SELECT id, file_path FROM image_features WHERE telegram_message_id = ?",
                    (telegram_message_id,)
                )
                result = cursor.fetchone()
                
                if not result:
                    self.logger.warning(f"No image found with telegram_message_id: {telegram_message_id}")
                    return False
                
                img_id, file_path = result
                
                # 清理OCR文本
                cleaned_ocr_text = self._clean_text(ocr_text)
                
                # 更新OCR结果
                cursor.execute(
                    "UPDATE image_features SET ocr_text = ?, ocr_status = 'completed', ocr_fail_count = 0, updated_time = ? WHERE id = ?",
                    (cleaned_ocr_text, time.time(), img_id)
                )
                self.conn.commit()
                
                self.logger.info(f"Manually set OCR result for {file_path} (message_id: {telegram_message_id}): '{ocr_text}'")
                return True
                
            except Exception as e:
                self.logger.error(f"Failed to set manual OCR result for message_id {telegram_message_id}: {e}")
                self.conn.rollback()
                return False
    
    def set_manual_ocr_result_by_hash(self, file_hash: str, ocr_text: str) -> bool:
        """
        通过file_hash手动设置图片的OCR结果（支持没有message_id的图片）。
        将OCR文本设置为指定内容，状态修改为'completed'，失败计数重置为0。
        
        Args:
            file_hash: 文件哈希值
            ocr_text: 要设置的OCR文本内容
            
        Returns:
            bool: 成功返回True，失败返回False
        """
        if not file_hash or not isinstance(ocr_text, str):
            self.logger.warning("Invalid parameters for set_manual_ocr_result_by_hash")
            return False
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                # 查找对应的图片记录
                cursor.execute(
                    "SELECT id, file_path FROM image_features WHERE file_hash = ?",
                    (file_hash,)
                )
                result = cursor.fetchone()
                
                if not result:
                    self.logger.warning(f"No image found with file_hash: {file_hash}")
                    return False
                
                img_id, file_path = result
                
                # 清理OCR文本
                cleaned_ocr_text = self._clean_text(ocr_text)
                
                # 更新OCR结果
                cursor.execute(
                    "UPDATE image_features SET ocr_text = ?, ocr_status = 'completed', ocr_fail_count = 0, updated_time = ? WHERE id = ?",
                    (cleaned_ocr_text, time.time(), img_id)
                )
                self.conn.commit()
                
                # 更新内存缓存
                self._update_ocr_cache(file_path, cleaned_ocr_text)
                
                self.logger.info(f"Manually set OCR result for {file_path} (file_hash: {file_hash}): '{ocr_text}'")
                return True
                
            except Exception as e:
                self.logger.error(f"Failed to set manual OCR result for file_hash {file_hash}: {e}")
                self.conn.rollback()
                return False
    
    def set_message_id_by_hash(self, file_hash: str, message_id: str) -> bool:
        """
        通过file_hash设置图片的Telegram消息ID（仅限不存在message_id的记录）。
        
        Args:
            file_hash: 文件哈希值
            message_id: Telegram消息ID
            
        Returns:
            bool: 成功返回True，失败返回False
        """
        if not file_hash or not message_id:
            self.logger.warning("Invalid parameters for set_message_id_by_hash")
            return False
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                # 查找对应的图片记录，确保没有message_id
                cursor.execute(
                    "SELECT id, file_path, telegram_message_id FROM image_features WHERE file_hash = ?",
                    (file_hash,)
                )
                result = cursor.fetchone()
                
                if not result:
                    self.logger.warning(f"No image found with file_hash: {file_hash}")
                    return False
                
                img_id, file_path, existing_message_id = result
                
                # 检查是否已有message_id
                if existing_message_id:
                    self.logger.warning(f"Image already has message_id: {existing_message_id}")
                    return False
                
                # 更新message_id
                cursor.execute(
                    "UPDATE image_features SET telegram_message_id = ?, updated_time = ? WHERE id = ?",
                    (message_id, time.time(), img_id)
                )
                self.conn.commit()
                
                self.logger.info(f"Set message_id for {file_path} (file_hash: {file_hash}): '{message_id}'")
                return True
                
            except Exception as e:
                self.logger.error(f"Failed to set message_id for file_hash {file_hash}: {e}")
                self.conn.rollback()
                return False

    def clear_ocr_result(self, telegram_message_id: str) -> bool:
        """
        清除指定消息ID的图片的OCR结果。
        将OCR文本清空，状态修改为'pending'，失败计数重置为0。
        
        Args:
            telegram_message_id: Telegram消息ID
            
        Returns:
            bool: 成功返回True，失败返回False
        """
        if not telegram_message_id:
            self.logger.warning("Invalid telegram_message_id for clear_ocr_result")
            return False
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                # 查找对应的图片记录
                cursor.execute(
                    "SELECT id, file_path FROM image_features WHERE telegram_message_id = ?",
                    (telegram_message_id,)
                )
                result = cursor.fetchone()
                
                if not result:
                    self.logger.warning(f"No image found with telegram_message_id: {telegram_message_id}")
                    return False
                
                img_id, file_path = result
                
                # 清除OCR结果并重置状态
                cursor.execute(
                    "UPDATE image_features SET ocr_text = '', ocr_status = 'pending', ocr_fail_count = 0, updated_time = ? WHERE id = ?",
                    (time.time(), img_id)
                )
                self.conn.commit()
                
                # 从内存缓存中移除
                self._remove_from_ocr_cache(file_path)
                
                self.logger.info(f"Cleared OCR result for {file_path} (message_id: {telegram_message_id})")
                return True
                
            except Exception as e:
                self.logger.error(f"Failed to clear OCR result for message_id {telegram_message_id}: {e}")
                self.conn.rollback()
                return False

    def get_ocr_by_message_id(self, telegram_message_id: str) -> Optional[str]:
        """
        通过消息ID获取图片的OCR结果。
        
        Args:
            telegram_message_id: Telegram消息ID
            
        Returns:
            Optional[str]: OCR文本，如果没有结果或未找到则返回None
        """
        if not telegram_message_id:
            self.logger.warning("Invalid telegram_message_id for get_ocr_by_message_id")
            return None
        
        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "SELECT ocr_text FROM image_features WHERE telegram_message_id = ?",
                    (telegram_message_id,)
                )
                result = cursor.fetchone()
                
                if not result:
                    self.logger.warning(f"No image found with telegram_message_id: {telegram_message_id}")
                    return None
                
                ocr_text = result[0]
                return ocr_text if ocr_text else None
                
            except Exception as e:
                self.logger.error(f"Failed to get OCR result for message_id {telegram_message_id}: {e}")
                return None

    def _hamming_distance(self, hash1: str, hash2: str) -> int:
        """计算两个哈希字符串之间的汉明距离"""
        if len(hash1) != len(hash2):
            self.logger.warning(f"Comparing hashes of different lengths: {hash1} ({len(hash1)}) vs {hash2} ({len(hash2)})")
            return 64
        return sum(c1 != c2 for c1, c2 in zip(hash1, hash2))

    def search_similar_images(self, query_image_path: str, threshold: int = 5, max_results: int = 3,
                              include_ocr_text: bool = False) -> List[Dict]:
        """
        搜索相似图像，返回包含文件路径和相关信息的字典列表。
        threshold: 感知哈希的最大汉明距离，低于此距离视为相似。
        max_results: 返回的最大结果数量。
        include_ocr_text: 是否在结果中包含 OCR 文本（默认不取，避免全表读取大字段）。
        """
        query_features = self._extract_features(query_image_path, ocr_needed=False)
        if not query_features:
            self.logger.warning(f"Could not extract features from query image: {query_image_path}")
            return []

        select_columns = 'file_path, telegram_message_id, file_hash, updated_time'
        if include_ocr_text:
            select_columns += ', ocr_text'

        def build_result(row, similarity: float) -> Dict:
            result = {
                'path': row[0],
                'telegram_message_id': row[1],
                'file_hash': row[2],
                'updated_time': row[3],
                'similarity': similarity,
            }
            if include_ocr_text:
                result['ocr_text'] = row[4] if len(row) > 4 else ''
            return result

        with self._db_lock:
            cursor = self.conn.cursor()

            try:
                cursor.execute(
                    f'SELECT {select_columns} FROM image_features WHERE file_hash = ?',
                    (query_features['file_hash'],),
                )
                exact_match = cursor.fetchone()
                if exact_match:
                    self.logger.info(f"Exact match found for {query_image_path}: {exact_match[0]}")
                    return [build_result(exact_match, 1.0)]

                results = []
                query_phash = query_features['phash']

                # The default threshold is intentionally loose enough for near-duplicates,
                # while exact dedupe callers can force hash equality with threshold=0.
                if threshold <= 0:
                    # 相同 pHash 可以走 idx_phash，无需扫描全表。
                    cursor.execute(
                        f'SELECT {select_columns} FROM image_features WHERE phash = ?',
                        (query_phash,),
                    )
                    for row in cursor.fetchall():
                        results.append(build_result(row, 1.0))
                else:
                    # 只读取比较所需列，并分批处理以限制内存占用。
                    cursor.execute(
                        'SELECT file_path, phash, telegram_message_id, file_hash, updated_time '
                        'FROM image_features WHERE phash IS NOT NULL'
                    )
                    while True:
                        batch = cursor.fetchmany(1000)
                        if not batch:
                            break
                        for file_path, phash, msg_id, file_hash, updated_time in batch:
                            if not phash:
                                continue
                            distance = self._hamming_distance(query_phash, phash)
                            if distance <= threshold:
                                results.append({
                                    'path': file_path,
                                    'telegram_message_id': msg_id,
                                    'file_hash': file_hash,
                                    'updated_time': updated_time,
                                    'similarity': 1.0 - (distance / 64.0),
                                })

                results.sort(key=lambda x: x['similarity'], reverse=True)
                top_results = results[:max_results]

                if include_ocr_text and top_results:
                    # 仅在调用方需要时回查命中项的 OCR 文本。
                    placeholders = ','.join(['?'] * len(top_results))
                    cursor.execute(
                        f'SELECT file_path, ocr_text FROM image_features WHERE file_path IN ({placeholders})',
                        [result['path'] for result in top_results],
                    )
                    texts = {row[0]: row[1] for row in cursor.fetchall()}
                    for result in top_results:
                        result.setdefault('ocr_text', texts.get(result['path']) or '')

                self.logger.info(f"Found {len(results)} similar images for {query_image_path} (threshold={threshold}).")
                return top_results

            except Exception as e:
                self.logger.error(f"Error during similarity search: {e}")
                return []

    def search_by_text(self, keywords: str, max_results: int = 3, search_mode: str = 'exact') -> List[Dict]:
        """
        根据关键字搜索，支持多种搜索模式。
        
        Args:
            keywords: 搜索关键词
            max_results: 最大返回结果数
            search_mode: 搜索模式
                - 'exact': 精确匹配模式（默认），直接使用关键词进行匹配，不分词
                - 'comprehensive': 全面搜索模式，使用关键词+分词结果进行匹配
                - 'contains': 字符串包含搜索（内存遍历），最基础但最准确
        """
        try:
            cleaned_keywords = keywords.strip()
            if not cleaned_keywords:
                self.logger.warning(f"Query keywords empty after cleaning: '{keywords}'")
                return []

            if search_mode == 'comprehensive':
                return self._comprehensive_search(cleaned_keywords, max_results)
            elif search_mode == 'contains':
                return self._memory_contains_search(cleaned_keywords, max_results)
            else:
                return self._exact_match_search(cleaned_keywords, max_results)
                    
        except Exception as e:
            self.logger.error(f"Error during text search: {e}")
            return []
    
    def _fts_match_query(self, variants: List[str]) -> Optional[str]:
        """把简繁变体转成 FTS5 短语查询；任一变体过短时返回 None 以回退 LIKE。"""
        normalized = []
        for variant in variants:
            if not isinstance(variant, str):
                continue
            variant = variant.strip()
            if not variant:
                continue
            # trigram 分词器无法索引少于 3 个字符的子串。
            if len(variant) < 3:
                return None
            if variant not in normalized:
                normalized.append(variant)

        if not normalized:
            return None
        return ' OR '.join('"' + variant.replace('"', '""') + '"' for variant in normalized)

    def _search_paths_with_fts(self, variants: List[str], limit: int) -> Optional[List[tuple]]:
        """使用 FTS5 trigram 索引查询；索引不可用或查询失败时返回 None。"""
        if not self._fts_enabled:
            return None
        match_query = self._fts_match_query(variants)
        if not match_query:
            return None

        try:
            with self._db_lock:
                cursor = self.conn.cursor()
                cursor.execute('''
                    SELECT f.file_path, f.telegram_message_id, f.updated_time
                    FROM image_text_search
                    JOIN image_features f ON f.id = image_text_search.rowid
                    WHERE image_text_search MATCH ? AND f.ocr_status = 'completed'
                    ORDER BY f.updated_time DESC LIMIT ?
                ''', (match_query, limit))
                return cursor.fetchall()
        except sqlite3.Error as e:
            self.logger.warning(f"FTS text search failed ({e}); falling back to LIKE.")
            return None

    def _search_paths_with_like(self, variants: List[str], limit: int) -> List[tuple]:
        with self._db_lock:
            cursor = self.conn.cursor()
            where_clauses = ["ocr_text LIKE ?" for _ in variants]
            where_sql = ' OR '.join(where_clauses)
            query_params = [f"%{variant}%" for variant in variants] + [limit]

            cursor.execute(f'''
                SELECT file_path, telegram_message_id, updated_time FROM image_features
                WHERE ocr_status = 'completed' AND ({where_sql})
                ORDER BY updated_time DESC LIMIT ?
            ''', query_params)
            return cursor.fetchall()

    def _search_paths(self, variants: List[str], limit: int) -> List[tuple]:
        """优先使用 FTS5，不可用时回退到 LIKE。"""
        rows = self._search_paths_with_fts(variants, limit)
        if rows is not None:
            return rows
        return self._search_paths_with_like(variants, limit)

    def _exact_match_search(self, keywords: str, max_results: int) -> List[Dict]:
        """
        精确匹配搜索：直接使用关键词进行LIKE匹配，不分词。
        支持简繁体互查；FTS5 可用时优先走 trigram 索引。
        """
        with self._db_lock:
            try:
                variants = self._get_keyword_variants(keywords)
                rows = self._search_paths(variants, max_results)

                results = [{
                    'path': row[0],
                    'telegram_message_id': row[1],
                    'updated_time': row[2],
                    'search_method': 'EXACT'
                } for row in rows]

                self.logger.info(f"Exact match search for '{keywords}' found {len(results)} results")
                return results

            except Exception as e:
                self.logger.error(f"Exact match search failed: {e}")
                return []

    def _comprehensive_search(self, keywords: str, max_results: int) -> List[Dict]:
        """
        全面搜索：使用关键词本身 + 分词后的词汇进行搜索。
        结果去重，按更新时间排序。
        """
        with self._db_lock:
            try:
                results_map = {}  # 使用字典去重，key为file_path

                # 1. 首先搜索完整关键词
                exact_results = self._exact_match_search(keywords, max_results * 2)
                for result in exact_results:
                    results_map[result['path']] = result

                # 2. 对关键词进行分词
                query_tokens = self._tokenize_text(keywords)

                if query_tokens:
                    # 获取所有分词的简繁体变体
                    all_variants = self._get_all_variants(query_tokens)

                    # 3. 任一分词匹配即可（FTS5 优先，短词回退 LIKE）
                    rows = self._search_paths(all_variants, max_results * 2)

                    for row in rows:
                        if row[0] not in results_map:
                            results_map[row[0]] = {
                                'path': row[0],
                                'telegram_message_id': row[1],
                                'updated_time': row[2],
                                'search_method': 'COMPREHENSIVE'
                            }

                # 4. 返回结果，按更新时间排序
                final_results = list(results_map.values())
                final_results.sort(key=lambda x: x.get('updated_time', 0), reverse=True)

                self.logger.info(f"Comprehensive search for '{keywords}' found {len(final_results)} unique results")
                return final_results[:max_results]

            except Exception as e:
                self.logger.error(f"Comprehensive search failed: {e}")
                return []
    
    def _memory_contains_search(self, keywords: str, max_results: int) -> List[Dict]:
        """
        内存遍历搜索：在内存中遍历所有OCR文本，查找包含关键词的记录。
        这是最基础但也最准确的搜索方式。
        """
        try:
            variants = [v.lower() for v in self._get_keyword_variants(keywords)]

            matched_paths = []
            with self._cache_lock:
                for file_path, ocr_text in self._ocr_cache.items():
                    ocr_lower = ocr_text.lower()
                    if any(variant in ocr_lower for variant in variants):
                        matched_paths.append(file_path)
                        if len(matched_paths) >= max_results * 10:
                            break

            if not matched_paths:
                self.logger.info(f"Memory contains search for '{keywords}' found 0 results")
                return []
            
            with self._db_lock:
                cursor = self.conn.cursor()
                placeholders = ','.join(['?'] * len(matched_paths))
                cursor.execute(f'''
                    SELECT file_path, telegram_message_id, updated_time 
                    FROM image_features 
                    WHERE file_path IN ({placeholders})
                    ORDER BY updated_time DESC
                ''', matched_paths)
                
                results = [{
                    'path': row[0],
                    'telegram_message_id': row[1],
                    'updated_time': row[2],
                    'search_method': 'CONTAINS'
                } for row in cursor.fetchall()]
            
            self.logger.info(f"Memory contains search for '{keywords}' found {len(results)} results")
            return results[:max_results]
            
        except Exception as e:
            self.logger.error(f"Memory contains search failed: {e}")
            return []
    
    def _get_keyword_variants(self, keyword: str) -> List[str]:
        """
        获取单个关键词的简繁体变体。
        不进行分词，保持关键词完整。
        """
        if not hasattr(self, 'cc_s2t') or not hasattr(self, 'cc_t2s'):
            return [keyword]
        
        try:
            variants = [keyword]  # 原始关键词
            
            # 生成繁体变体
            traditional = self.cc_s2t.convert(keyword)
            if traditional != keyword and traditional not in variants:
                variants.append(traditional)
            
            # 生成简体变体
            simplified = self.cc_t2s.convert(keyword)
            if simplified != keyword and simplified not in variants:
                variants.append(simplified)
            
            return variants
        except Exception as e:
            self.logger.debug(f"Failed to get variants for '{keyword}': {e}")
            return [keyword]

    def update_archived_file_paths(self, path_mappings: List[Tuple[str, str]]):
        """
        批量更新数据库中图片的file_path，并同步更新内存缓存。
        path_mappings: 列表，每个元素为 (old_path, new_path)
        """
        if not path_mappings:
            return

        with self._db_lock:
            cursor = self.conn.cursor()
            try:
                # Use executemany for efficient bulk updates
                cursor.executemany(
                    "UPDATE image_features SET file_path = ? WHERE file_path = ?",
                    [(new_path, old_path) for old_path, new_path in path_mappings]
                )
                self.conn.commit()
                self.logger.info(f"Successfully updated {len(path_mappings)} file paths in database after archiving.")
                
                # 更新内存缓存中的路径
                with self._cache_lock:
                    for old_path, new_path in path_mappings:
                        if old_path in self._ocr_cache:
                            self._ocr_cache[new_path] = self._ocr_cache.pop(old_path)
                self.logger.info(f"Updated {len(path_mappings)} file paths in OCR cache.")
                
            except Exception as e:
                self.logger.error(f"Failed to update file paths in database during archiving: {e}")
                self.conn.rollback()

    def clean_all_ocr_texts(self) -> Dict[str, int]:
        """
        批量清理数据库中所有已完成OCR的文本，移除噪声字符。
        返回处理统计信息。
        """
        with self._db_lock:
            cursor = self.conn.cursor()
            stats = {'total': 0, 'cleaned': 0, 'unchanged': 0, 'errors': 0}
            
            try:
                # 获取所有已完成OCR的记录
                cursor.execute(
                    "SELECT id, file_path, ocr_text FROM image_features WHERE ocr_status = 'completed' AND ocr_text IS NOT NULL AND ocr_text != ''"
                )
                records = cursor.fetchall()
                stats['total'] = len(records)
                
                self.logger.info(f"Starting OCR text cleaning for {stats['total']} records...")
                
                for img_id, file_path, original_text in records:
                    try:
                        if not original_text:
                            stats['unchanged'] += 1
                            continue
                        
                        cleaned_text = self._clean_text(original_text)
                        
                        if cleaned_text != original_text:
                            # 更新清理后的文本
                            cursor.execute(
                                "UPDATE image_features SET ocr_text = ?, updated_time = ? WHERE id = ?",
                                (cleaned_text, time.time(), img_id)
                            )
                            stats['cleaned'] += 1
                            self.logger.debug(f"Cleaned OCR text for {file_path}: '{original_text}' -> '{cleaned_text}'")
                        else:
                            stats['unchanged'] += 1
                            
                    except Exception as e:
                        self.logger.error(f"Error cleaning OCR text for image id {img_id}: {e}")
                        stats['errors'] += 1
                
                # 提交所有更改
                self.conn.commit()
                
                self.logger.info(f"OCR text cleaning completed: {stats}")
                return stats
                
            except Exception as e:
                self.logger.error(f"Error during batch OCR text cleaning: {e}")
                self.conn.rollback()
                stats['errors'] = stats['total']
                return stats

    def cleanup_ocr_resources(self):
        """清理OCR引擎占用的内存资源"""
        if self._ocr_mode != 'paddle':
            return

        try:
            if hasattr(self, 'ocr_engine') and self.ocr_engine is not None:
                if hasattr(self.ocr_engine, 'text_detector'):
                    del self.ocr_engine.text_detector
                if hasattr(self.ocr_engine, 'text_recognizer'):
                    del self.ocr_engine.text_recognizer
                if hasattr(self.ocr_engine, 'text_classifier'):
                    del self.ocr_engine.text_classifier

                del self.ocr_engine
                self.ocr_engine = None
                gc.collect()
                self.logger.info("OCR resources cleaned up successfully")
        except Exception as e:
            self.logger.warning(f"Failed to cleanup OCR resources: {e}")
    
    def reinitialize_ocr(self):
        """兼容性保留方法；懒加载模式下无需主动重建 OCR 引擎。"""
        self.logger.info("OCR engine will be lazy-loaded when needed")

    def close(self):
        """关闭数据库连接并清理资源"""
        # 清理OCR资源
        self.cleanup_ocr_resources()
        
        # 关闭数据库连接
        if self.conn:
            self.conn.close()
            self.logger.info("Database connection closed.")
