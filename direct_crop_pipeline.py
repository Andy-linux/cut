#!/usr/bin/env python3
"""逐图独立裁切流水线：基于全量水印检测 CSV + R2 key 列表，每图直接裁切并回传 R2。

与 post_crop_pipeline.py 的区别
---------------------------------
- 任务列表：r2_keys.txt（每行一个 R2 object key，格式 post_id/image_index.webp）
- 检测数据：全量 CSV，每张图均有独立检测记录（custom_id = post_id_image_index）
- 裁切策略：每张图直接使用自身 bbox 调用 decide_crop_for_image()，无 post 级汇聚推断
- 下载 URL ：{base_url}/{r2_key}
- 上传 key ：{r2_prefix}/{r2_key}
- 无需 parquet metadata，无 post 级分组逻辑
"""

from __future__ import annotations

import argparse
import ast
import csv
import gc
import io
import json
import logging
import multiprocessing
import os
import random
import signal
import threading
import time
from concurrent.futures import (
    FIRST_COMPLETED,
    Future,
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    wait,
)
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import requests
from PIL import Image, ImageOps
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter

try:
    from cut.wm_crop_policy import (
        BBoxNorm,
        CropConfig,
        KeepBoxNorm,
        decide_crop_for_image,
    )
except ModuleNotFoundError:
    from wm_crop_policy import (  # type: ignore
        BBoxNorm,
        CropConfig,
        KeepBoxNorm,
        decide_crop_for_image,
    )


TRUE_VALUES = {"1", "t", "true", "y", "yes"}
ENV_PATH_CANDIDATES = (
    Path(__file__).resolve().parent / ".env",
    Path(__file__).resolve().parent.parent / "env" / ".env",
    Path(__file__).resolve().parent.parent / ".env",
)
REQUIRED_R2_ENV_KEYS = (
    "R2_ACCOUNT_ID",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
    "R2_BUCKET",
)


# ---------------------------------------------------------------------------
# 环境变量 / 工具函数
# ---------------------------------------------------------------------------

def load_env_file() -> Optional[Path]:
    """按优先级加载 .env 文件。"""
    for env_path in ENV_PATH_CANDIDATES:
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=False)
            return env_path
    load_dotenv(override=False)
    return None


def get_env_str(name: str, default: Optional[str] = None) -> Optional[str]:
    """读取环境变量，空字符串视为未设置。"""
    value = os.getenv(name)
    if value is None:
        return default
    stripped = value.strip()
    return stripped or default


def get_env_int(name: str, default: int) -> int:
    value = get_env_str(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是整数，当前值: {value}") from exc


def get_env_float(name: str, default: float) -> float:
    value = get_env_str(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是浮点数，当前值: {value}") from exc


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_bool(value: object) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in TRUE_VALUES


def parse_bboxes(raw_value: object) -> List[BBoxNorm]:
    """安全解析 bbox 列表，兼容 JSON 字符串与空值。"""
    if raw_value is None:
        return []
    if isinstance(raw_value, list):
        parsed = raw_value
    else:
        text = str(raw_value).strip()
        if not text or text in {"[]", "None", "nan", "NaN"}:
            return []
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                parsed = ast.literal_eval(text)
            except (ValueError, SyntaxError):
                return []

    bboxes: List[BBoxNorm] = []
    for item in parsed:
        if not isinstance(item, list) or len(item) < 4:
            continue
        try:
            y1 = float(item[0])
            x1 = float(item[1])
            y2 = float(item[2])
            x2 = float(item[3])
        except (TypeError, ValueError):
            continue
        ymin = min(max(y1, 0.0), 1.0)
        xmin = min(max(x1, 0.0), 1.0)
        ymax = min(max(y2, 0.0), 1.0)
        xmax = min(max(x2, 0.0), 1.0)
        if ymax <= ymin or xmax <= xmin:
            continue
        bboxes.append(BBoxNorm(ymin=ymin, xmin=xmin, ymax=ymax, xmax=xmax, score=1.0))
    return bboxes


def backoff_sleep(base: float, attempt: int, jitter: float = 0.2) -> None:
    delay = max(0.0, base) * (2 ** attempt) + random.uniform(0.0, max(0.0, jitter))
    if delay > 0.0:
        time.sleep(delay)


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------

@dataclass
class DetectionRow:
    """单张图检测结果（full-coverage 模式，每图均有记录）。"""

    custom_id: str
    has_watermark: bool
    bboxes: List[BBoxNorm]


@dataclass
class ImageTask:
    """单张图处理任务。"""

    r2_key: str       # 原始 R2 object key，例如 10012761/0.webp
    post_id: str
    image_index: int
    custom_id: str    # post_id_image_index


# ---------------------------------------------------------------------------
# 线程安全工具
# ---------------------------------------------------------------------------

class JsonlAppendLogger:
    """线程安全 JSONL 追加日志器。"""

    def __init__(self, file_path: str):
        self.file_path = Path(file_path)
        self._lock = threading.Lock()
        if self.file_path.parent and not self.file_path.parent.exists():
            self.file_path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: Dict[str, Any]) -> None:
        with self._lock:
            with open(self.file_path, "a", encoding="utf-8") as fp:
                fp.write(json.dumps(record, ensure_ascii=False) + "\n")
                fp.flush()


class ThreadSafeStats:
    """线程安全全局统计。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.total = 0
        self.uploaded = 0
        self.failed = 0
        self.skipped = 0

    def add(
        self,
        total: int = 0,
        uploaded: int = 0,
        failed: int = 0,
        skipped: int = 0,
    ) -> None:
        with self._lock:
            self.total += total
            self.uploaded += uploaded
            self.failed += failed
            self.skipped += skipped

    def snapshot(self) -> Tuple[int, int, int, int]:
        with self._lock:
            return self.total, self.uploaded, self.failed, self.skipped


class _ExecutorShuttingDown(Exception):
    """内部控制流：执行器正在关闭。"""


def _is_executor_shutdown_error(exc: BaseException) -> bool:
    if not isinstance(exc, RuntimeError):
        return False
    return "cannot schedule new futures after shutdown" in str(exc).lower()


# ---------------------------------------------------------------------------
# 网络客户端
# ---------------------------------------------------------------------------

class DownloadClient:
    """基于 requests.Session 的长连接下载客户端。"""

    def __init__(
        self,
        pool_connections: int,
        connect_timeout: float,
        read_timeout: float,
        retries: int,
        retry_base: float,
        adapter_retries: int,
    ):
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.retries = retries
        self.retry_base = retry_base
        self.session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=max(1, pool_connections),
            pool_maxsize=max(1, pool_connections),
            max_retries=max(0, adapter_retries),
            pool_block=True,
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({"User-Agent": "wm-direct-crop/1.0"})

    def close(self) -> None:
        self.session.close()

    def download(self, url: str) -> Tuple[Optional[bytes], Optional[str]]:
        """下载，失败时按指数退避重试。"""
        last_error: Optional[str] = None
        max_attempts = 1 + max(0, self.retries)
        for attempt in range(max_attempts):
            try:
                response = self.session.get(
                    url, timeout=(self.connect_timeout, self.read_timeout)
                )
                status = response.status_code
                if status >= 500:
                    raise requests.HTTPError(f"HTTP {status}", response=response)
                if status >= 400:
                    return None, f"HTTP {status}"
                return response.content, None
            except requests.RequestException as exc:
                last_error = str(exc)
                if attempt + 1 < max_attempts:
                    logging.warning(
                        "下载重试: url=%s attempt=%d/%d error=%s",
                        url, attempt + 1, max_attempts, last_error,
                    )
                    backoff_sleep(self.retry_base, attempt)
        return None, last_error


class R2UploadClient:
    """R2 上传客户端。"""

    def __init__(
        self,
        dry_run: bool,
        r2_prefix: str,
        max_pool_connections: int,
        retry_base: float,
    ):
        self.dry_run = dry_run
        self.r2_prefix = r2_prefix.rstrip("/")
        self.max_pool_connections = max_pool_connections
        self.retry_base = retry_base
        self._uploader: Optional[Dict[str, Any]] = None
        self._init_uploader()

    def _init_uploader(self) -> None:
        try:
            import boto3
            from botocore.client import Config
        except Exception as exc:
            if self.dry_run:
                return
            raise RuntimeError(f"无法初始化 R2 上传器，请安装 boto3/botocore: {exc}")

        account_id = os.environ.get("R2_ACCOUNT_ID")
        access_key = os.environ.get("R2_ACCESS_KEY_ID")
        secret_key = os.environ.get("R2_SECRET_ACCESS_KEY")
        bucket = os.environ.get("R2_BUCKET")
        endpoint = os.environ.get(
            "R2_ENDPOINT", f"https://{account_id}.r2.cloudflarestorage.com"
        )

        if not self.dry_run and (
            not account_id or not access_key or not secret_key or not bucket
        ):
            raise RuntimeError(
                "缺少 R2 环境变量: R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/"
                "R2_SECRET_ACCESS_KEY/R2_BUCKET"
            )

        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="auto",
            config=Config(
                signature_version="s3v4",
                retries={"max_attempts": 3, "mode": "standard"},
                max_pool_connections=max(1, self.max_pool_connections),
            ),
        )
        self._uploader = {"client": client, "bucket": bucket}

    def make_key(self, r2_key: str) -> str:
        """上传 key = prefix/r2_key，例如 cut/10012761/0.webp。"""
        if self.r2_prefix:
            return f"{self.r2_prefix}/{r2_key}"
        return r2_key

    def upload(
        self,
        r2_key: str,
        payload: bytes,
        retries: int,
        content_type: str = "image/webp",
    ) -> Tuple[bool, str, Optional[str]]:
        """上传到 R2，返回 (success, upload_key, error)。"""
        key = self.make_key(r2_key)
        if self.dry_run:
            return True, key, None

        if self._uploader is None:
            return False, key, "上传器未初始化"

        client = self._uploader["client"]
        bucket = self._uploader["bucket"]
        last_error: Optional[str] = None
        max_attempts = 1 + max(0, retries)
        for attempt in range(max_attempts):
            try:
                client.put_object(
                    Bucket=bucket, Key=key, Body=payload, ContentType=content_type
                )
                return True, key, None
            except Exception as exc:
                last_error = str(exc)
                if attempt + 1 < max_attempts:
                    logging.warning(
                        "上传重试: key=%s attempt=%d/%d error=%s",
                        key, attempt + 1, max_attempts, last_error,
                    )
                    backoff_sleep(self.retry_base, attempt)
        logging.error("上传失败: %s 错误: %s", key, last_error)
        return False, key, last_error


# ---------------------------------------------------------------------------
# 进程池 worker（与 post_crop_pipeline 保持一致）
# ---------------------------------------------------------------------------

def crop_encode_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    """进程池 worker：按计划裁切并编码为 WebP。"""
    image_bytes = task["image_bytes"]
    rect_norm = task.get("crop_rect_norm")
    should_apply = bool(task.get("plan_applied", False))
    webp_quality = int(task.get("webp_quality", 90))
    webp_method = int(task.get("webp_method", 6))

    try:
        if not should_apply or not rect_norm:
            return {"ok": True, "payload": image_bytes, "applied": False, "error": None}

        with Image.open(io.BytesIO(image_bytes)) as image:
            image = ImageOps.exif_transpose(image)
            width, height = image.size
            top, left, bottom, right = rect_norm
            x0 = max(0, min(width - 1, int(round(float(left) * width))))
            y0 = max(0, min(height - 1, int(round(float(top) * height))))
            x1 = max(x0 + 1, min(width, int(round(float(right) * width))))
            y1 = max(y0 + 1, min(height, int(round(float(bottom) * height))))
            cropped = image.crop((x0, y0, x1, y1))
            if cropped.mode != "RGB":
                cropped = cropped.convert("RGB")
            out_buf = io.BytesIO()
            cropped.save(out_buf, format="WEBP", quality=webp_quality, method=webp_method)
            return {"ok": True, "payload": out_buf.getvalue(), "applied": True, "error": None}
    except Exception as exc:
        return {"ok": False, "payload": None, "applied": False, "error": str(exc)}


# ---------------------------------------------------------------------------
# 数据加载
# ---------------------------------------------------------------------------

def parse_r2_key(r2_key: str) -> Optional[Tuple[str, int]]:
    """解析 r2_key（post_id/image_index.webp）为 (post_id, image_index)。"""
    r2_key = r2_key.strip()
    if not r2_key:
        return None
    stem = r2_key[:-5] if r2_key.endswith(".webp") else r2_key
    if "/" not in stem:
        return None
    post_id, index_str = stem.rsplit("/", 1)
    if not post_id:
        return None
    try:
        return post_id, int(index_str)
    except ValueError:
        return None


def load_r2_keys(path: str) -> List[str]:
    """加载 r2_keys.txt，返回有效 key 列表（去空行）。"""
    keys: List[str] = []
    with open(path, "r", encoding="utf-8") as fp:
        for line in fp:
            key = line.strip()
            if key:
                keys.append(key)
    return keys


def load_detection_all(
    csv_path: str,
    key_filter: Optional[Set[str]] = None,
) -> Dict[str, DetectionRow]:
    """加载全量检测 CSV，以 custom_id 为键。

    Args:
        csv_path: 检测 CSV 路径。
        key_filter: 若提供，仅加载集合内的 custom_id（节省内存）。
    """
    result: Dict[str, DetectionRow] = {}
    skipped = 0
    with open(csv_path, "r", encoding="utf-8", newline="") as fp:
        reader = csv.DictReader(fp)
        for row in reader:
            custom_id = str(row.get("custom_id", "")).strip()
            if not custom_id:
                skipped += 1
                continue
            if key_filter is not None and custom_id not in key_filter:
                continue
            result[custom_id] = DetectionRow(
                custom_id=custom_id,
                has_watermark=parse_bool(row.get("has_watermark", False)),
                bboxes=parse_bboxes(row.get("bboxes")),
            )
    if skipped > 0:
        logging.warning("检测 CSV 中有 %d 行 custom_id 为空，已跳过", skipped)
    return result


def load_uploaded_state(state_file: str) -> Set[str]:
    """从状态文件加载已成功上传的 r2_key 集合。"""
    state_path = Path(state_file)
    uploaded: Set[str] = set()
    if not state_path.exists():
        return uploaded
    with open(state_path, "r", encoding="utf-8") as fp:
        for line in fp:
            text = line.strip()
            if not text:
                continue
            try:
                record = json.loads(text)
            except json.JSONDecodeError:
                continue
            r2_key = str(record.get("r2_key", "")).strip()
            if r2_key:
                uploaded.add(r2_key)
    return uploaded


# ---------------------------------------------------------------------------
# 参数解析
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    """解析命令行参数，优先读取 DIRECT_CROP_* 环境变量，兼容 POST_CROP_* 并发设置。"""
    loaded_env_path = load_env_file()

    parser = argparse.ArgumentParser(
        description="逐图独立裁切：基于全量检测 CSV + R2 key 列表，每图直接裁切并回传 R2"
    )

    try:
        default_download_connect_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_CONNECT_TIMEOUT", 2.0
        )
        legacy_timeout = get_env_float("POST_CROP_DOWNLOAD_TIMEOUT", 12.0)
        default_download_read_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_READ_TIMEOUT", legacy_timeout
        )
        default_download_retries = get_env_int("POST_CROP_DOWNLOAD_RETRIES", 4)
        default_upload_retries = get_env_int("POST_CROP_UPLOAD_RETRIES", 4)
        default_download_workers = get_env_int("POST_CROP_DOWNLOAD_WORKERS", 512)
        default_process_workers = get_env_int(
            "POST_CROP_PROCESS_WORKERS", max(multiprocessing.cpu_count() - 2, 1)
        )
        default_upload_workers = get_env_int("POST_CROP_UPLOAD_WORKERS", 512)
        default_download_max_inflight = get_env_int(
            "POST_CROP_DOWNLOAD_MAX_INFLIGHT", 4096
        )
        default_process_max_inflight = get_env_int(
            "POST_CROP_PROCESS_MAX_INFLIGHT", 672
        )
        default_upload_max_inflight = get_env_int(
            "POST_CROP_UPLOAD_MAX_INFLIGHT", 4096
        )
        default_http_pool_connections = get_env_int(
            "POST_CROP_HTTP_POOL_CONNECTIONS", default_download_workers
        )
        default_http_adapter_retries = get_env_int("POST_CROP_HTTP_ADAPTER_RETRIES", 0)
        default_download_retry_base = get_env_float(
            "POST_CROP_DOWNLOAD_RETRY_BASE", 0.2
        )
        default_upload_retry_base = get_env_float("POST_CROP_UPLOAD_RETRY_BASE", 0.2)
        default_r2_pool_connections = get_env_int(
            "POST_CROP_R2_MAX_POOL_CONNECTIONS", default_upload_workers
        )
        default_max_images = get_env_int("DIRECT_CROP_MAX_IMAGES", 0)
    except ValueError as exc:
        parser.error(str(exc))

    # --- 必填输入 ---
    parser.add_argument(
        "--r2-keys",
        default=get_env_str("DIRECT_CROP_R2_KEYS"),
        help="R2 key 列表文件路径（每行一个 key，格式 post_id/image_index.webp）",
    )
    parser.add_argument(
        "--csv-path",
        default=get_env_str("DIRECT_CROP_CSV_PATH")
        or get_env_str("POST_CROP_CSV_PATH"),
        help="全量水印检测 CSV 路径",
    )

    # --- URL / 前缀 ---
    parser.add_argument(
        "--base-url",
        default=get_env_str(
            "DIRECT_CROP_BASE_URL", "https://porn-channel-data.mikolab.bid"
        ),
        help="下载基础 URL，最终下载地址为 {base_url}/{r2_key}",
    )
    parser.add_argument(
        "--r2-prefix",
        default=get_env_str("DIRECT_CROP_UPLOAD_PREFIX")
        or get_env_str("POST_CROP_UPLOAD_KEY_PREFIX", "cut"),
        help="上传 key 前缀，最终 key 为 {prefix}/{r2_key}",
    )

    # --- 控制 ---
    parser.add_argument(
        "--max-images",
        type=int,
        default=default_max_images,
        help="最多处理多少张图，0 表示不限制",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="仅打印计划，不下载不上传"
    )
    parser.add_argument(
        "--force", action="store_true", help="忽略历史状态，强制重传"
    )
    parser.add_argument("--verbose", action="store_true", help="输出详细日志")

    # --- 网络与重试 ---
    parser.add_argument(
        "--download-connect-timeout",
        type=float,
        default=default_download_connect_timeout,
    )
    parser.add_argument(
        "--download-read-timeout",
        type=float,
        default=default_download_read_timeout,
    )
    parser.add_argument(
        "--download-retries", type=int, default=default_download_retries
    )
    parser.add_argument(
        "--upload-retries", type=int, default=default_upload_retries
    )
    parser.add_argument(
        "--download-retry-base", type=float, default=default_download_retry_base
    )
    parser.add_argument(
        "--upload-retry-base", type=float, default=default_upload_retry_base
    )
    parser.add_argument(
        "--http-pool-connections",
        type=int,
        default=default_http_pool_connections,
    )
    parser.add_argument(
        "--http-adapter-retries", type=int, default=default_http_adapter_retries
    )

    # --- 并发 ---
    parser.add_argument(
        "--download-workers", type=int, default=default_download_workers
    )
    parser.add_argument(
        "--process-workers", type=int, default=default_process_workers
    )
    parser.add_argument(
        "--upload-workers", type=int, default=default_upload_workers
    )
    parser.add_argument(
        "--download-max-inflight", type=int, default=default_download_max_inflight
    )
    parser.add_argument(
        "--process-max-inflight", type=int, default=default_process_max_inflight
    )
    parser.add_argument(
        "--upload-max-inflight", type=int, default=default_upload_max_inflight
    )
    parser.add_argument(
        "--r2-max-pool-connections",
        type=int,
        default=default_r2_pool_connections,
    )

    # --- 日志 / 状态文件 ---
    parser.add_argument(
        "--state-file",
        default=get_env_str(
            "DIRECT_CROP_STATE_FILE",
            "output/state/direct_crop_uploaded_state.jsonl",
        ),
        help="成功上传状态文件 JSONL（用于断点续传）",
    )
    parser.add_argument(
        "--success-log",
        default=get_env_str(
            "DIRECT_CROP_SUCCESS_LOG",
            "output/logs/direct_crop_success.jsonl",
        ),
        help="成功日志 JSONL",
    )
    parser.add_argument(
        "--failed-log",
        default=get_env_str(
            "DIRECT_CROP_FAILED_LOG",
            "output/logs/direct_crop_failed.jsonl",
        ),
        help="失败日志 JSONL",
    )
    parser.add_argument(
        "--crop-log",
        default=get_env_str(
            "DIRECT_CROP_CROP_LOG",
            "output/logs/direct_crop_croplog.jsonl",
        ),
        help="裁切信息日志 JSONL",
    )

    args = parser.parse_args()

    if not args.r2_keys:
        parser.error("缺少 --r2-keys 或环境变量 DIRECT_CROP_R2_KEYS")
    if not args.csv_path:
        parser.error(
            "缺少 --csv-path 或环境变量 DIRECT_CROP_CSV_PATH / POST_CROP_CSV_PATH"
        )
    if not args.dry_run:
        missing_r2 = [k for k in REQUIRED_R2_ENV_KEYS if not get_env_str(k)]
        if missing_r2:
            parser.error("缺少 R2 环境变量: " + ", ".join(missing_r2))

    setattr(args, "_loaded_env_path", str(loaded_env_path) if loaded_env_path else "")
    return args


# ---------------------------------------------------------------------------
# 主处理流程
# ---------------------------------------------------------------------------

def process_images(args: argparse.Namespace) -> None:
    """主流程：加载数据 → 构建任务 → 三阶段流水线（下载/裁切/上传）。"""
    level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")

    loaded_env_path = str(getattr(args, "_loaded_env_path", "")).strip()
    if loaded_env_path:
        logging.info("已加载环境配置: %s", loaded_env_path)

    logging.info(
        "启动: dry_run=%s force=%s max_images=%d",
        args.dry_run, args.force, int(args.max_images),
    )

    # --- 加载 r2_keys ---
    logging.info("加载 R2 key 列表: %s", args.r2_keys)
    try:
        raw_keys = load_r2_keys(args.r2_keys)
    except OSError as exc:
        logging.error("读取 r2_keys 文件失败: %s", exc)
        return
    logging.info("R2 key 总数: %d", len(raw_keys))

    # --- 构建任务列表 ---
    all_tasks: List[ImageTask] = []
    skipped_parse = 0
    for r2_key in raw_keys:
        parsed = parse_r2_key(r2_key)
        if parsed is None:
            skipped_parse += 1
            continue
        post_id, image_index = parsed
        all_tasks.append(
            ImageTask(
                r2_key=r2_key,
                post_id=post_id,
                image_index=image_index,
                custom_id=f"{post_id}_{image_index}",
            )
        )

    if skipped_parse > 0:
        logging.warning("无法解析的 r2_key: %d 条，已跳过", skipped_parse)

    if args.max_images > 0:
        all_tasks = all_tasks[: args.max_images]

    logging.info("有效任务数: %d", len(all_tasks))
    if not all_tasks:
        logging.warning("无可处理任务，退出")
        return

    # --- 加载检测 CSV（按实际任务的 custom_id 过滤，节省内存） ---
    custom_id_filter: Set[str] = {t.custom_id for t in all_tasks}
    logging.info("加载检测 CSV: %s", args.csv_path)
    try:
        detections = load_detection_all(args.csv_path, key_filter=custom_id_filter)
    except OSError as exc:
        logging.error("读取检测 CSV 失败: %s", exc)
        return
    logging.info(
        "检测记录加载完成: %d 条（任务数 %d，覆盖率 %.1f%%）",
        len(detections),
        len(all_tasks),
        len(detections) / max(len(all_tasks), 1) * 100,
    )

    # --- 加载历史状态 ---
    uploaded_state: Set[str] = set()
    if args.force:
        logging.info("已启用 --force：忽略历史状态")
    else:
        uploaded_state = load_uploaded_state(args.state_file)
        logging.info("已加载历史成功状态: %d 条", len(uploaded_state))

    # --- 日志器 ---
    success_logger = JsonlAppendLogger(args.success_log)
    failed_logger = JsonlAppendLogger(args.failed_log)
    crop_logger = JsonlAppendLogger(args.crop_log)
    state_logger = JsonlAppendLogger(args.state_file)
    state_lock = threading.Lock()
    stats = ThreadSafeStats()

    # --- 并发参数 ---
    download_workers = max(1, int(args.download_workers))
    process_workers = max(1, int(args.process_workers))
    upload_workers = max(1, int(args.upload_workers))
    download_max_inflight = max(download_workers, int(args.download_max_inflight))
    process_max_inflight = max(process_workers, int(args.process_max_inflight))
    upload_max_inflight = max(upload_workers, int(args.upload_max_inflight))

    logging.info(
        "并发配置: download=%d process=%d upload=%d "
        "inflight(dl/proc/ul)=%d/%d/%d",
        download_workers, process_workers, upload_workers,
        download_max_inflight, process_max_inflight, upload_max_inflight,
    )

    uploader = R2UploadClient(
        dry_run=args.dry_run,
        r2_prefix=args.r2_prefix,
        max_pool_connections=max(1, int(args.r2_max_pool_connections)),
        retry_base=float(args.upload_retry_base),
    )
    download_client = DownloadClient(
        pool_connections=max(1, int(args.http_pool_connections)),
        connect_timeout=float(args.download_connect_timeout),
        read_timeout=float(args.download_read_timeout),
        retries=int(args.download_retries),
        retry_base=float(args.download_retry_base),
        adapter_retries=int(args.http_adapter_retries),
    )

    keep_box = KeepBoxNorm(ymin=0.0, xmin=0.0, ymax=1.0, xmax=1.0)
    cfg = CropConfig()
    base_url = args.base_url.rstrip("/")

    total_images = len(all_tasks)
    progress_interval = max(100, min(total_images // 20, 5000))
    progress_time_interval = 30.0

    # --- 三阶段队列 ---
    # key: Future, value: task context dict
    pending_downloads: Dict[Future, ImageTask] = {}
    proc_futures: Dict[Future, Dict[str, Any]] = {}
    upload_futures: Dict[Future, Dict[str, Any]] = {}

    completed_count = 0
    last_progress_time = time.monotonic()
    shutdown_event = threading.Event()

    # --- 内部：提交裁切任务 ---
    def _submit_crop(
        task: ImageTask,
        payload: bytes,
        width: int,
        height: int,
        process_executor: ProcessPoolExecutor,
    ) -> None:
        """计算裁切方案并提交到进程池。"""
        image_id = task.custom_id
        detection = detections.get(task.custom_id)

        if detection is not None and detection.has_watermark and detection.bboxes:
            plan = decide_crop_for_image(
                predicted_bboxes=detection.bboxes,
                image_width=width,
                image_height=height,
                keep_box=keep_box,
                cfg=cfg,
                image_id=image_id,
            )
        else:
            # 无水印或 CSV 中无记录：传空 bbox → decide_crop_for_image 返回 no-crop plan
            plan = decide_crop_for_image(
                predicted_bboxes=[],
                image_width=width,
                image_height=height,
                keep_box=keep_box,
                cfg=cfg,
                image_id=image_id,
            )

        plan_applied = bool(plan.applied)
        step_list = [
            {"direction": s.direction, "cut_ratio": s.cut_ratio}
            for s in plan.steps
        ]
        rect_norm = list(plan.crop_rect_norm) if plan_applied else None

        proc_task = {
            "image_bytes": payload,
            "plan_applied": plan_applied,
            "crop_rect_norm": rect_norm,
            "webp_quality": 90,
            "webp_method": 6,
        }
        proc_ctx: Dict[str, Any] = {
            "task": task,
            "steps": step_list,
            "crop_rect_norm": rect_norm,
            "plan_reason": plan.reason,
            "score": float(plan.score),
            "confidence": plan.confidence,
            "upload_key": uploader.make_key(task.r2_key),
        }

        # 背压：进程池满时阻塞等待空位
        while len(proc_futures) >= process_max_inflight:
            done_proc, _ = wait(list(proc_futures.keys()), return_when=FIRST_COMPLETED)
            _drain_proc(done_proc, process_executor)

        try:
            fut = process_executor.submit(crop_encode_worker, proc_task)
        except RuntimeError as exc:
            if _is_executor_shutdown_error(exc):
                raise _ExecutorShuttingDown("裁切执行器已关闭") from exc
            raise
        proc_futures[fut] = proc_ctx

    # --- 内部：消费裁切完成结果，提交上传 ---
    def _drain_proc(
        done_set: Set[Future], process_executor: ProcessPoolExecutor
    ) -> None:
        nonlocal completed_count
        for fut in done_set:
            ctx = proc_futures.pop(fut)
            task: ImageTask = ctx["task"]
            try:
                proc_result = fut.result()
            except Exception as exc:
                proc_result = {
                    "ok": False, "payload": None,
                    "applied": False, "error": str(exc),
                }

            if not bool(proc_result.get("ok")):
                error_msg = str(proc_result.get("error") or "裁切失败")
                stats.add(failed=1)
                completed_count += 1
                failed_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "stage": "crop",
                    "error": f"裁切失败: {error_msg}",
                })
                crop_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "applied": False,
                    "steps": ctx["steps"],
                    "crop_rect_norm": ctx["crop_rect_norm"],
                    "reason": f"裁切失败: {error_msg}",
                    "score": ctx["score"],
                    "confidence": ctx["confidence"],
                    "upload_key": ctx["upload_key"],
                })
                _maybe_log_progress()
                continue

            out_payload = proc_result.get("payload")
            if not isinstance(out_payload, bytes):
                stats.add(failed=1)
                completed_count += 1
                failed_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "stage": "crop",
                    "error": "裁切输出为空",
                })
                crop_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "applied": False,
                    "steps": ctx["steps"],
                    "crop_rect_norm": ctx["crop_rect_norm"],
                    "reason": "裁切输出为空",
                    "score": ctx["score"],
                    "confidence": ctx["confidence"],
                    "upload_key": ctx["upload_key"],
                })
                _maybe_log_progress()
                continue

            upload_ctx: Dict[str, Any] = {
                "task": task,
                "steps": ctx["steps"],
                "crop_rect_norm": ctx["crop_rect_norm"],
                "plan_reason": ctx["plan_reason"],
                "score": ctx["score"],
                "confidence": ctx["confidence"],
                "upload_key": ctx["upload_key"],
                "payload": out_payload,
                "applied_actual": bool(proc_result.get("applied", False)),
            }

            # 背压：上传队列满时阻塞等待
            while len(upload_futures) >= upload_max_inflight:
                done_ul, _ = wait(
                    list(upload_futures.keys()), return_when=FIRST_COMPLETED
                )
                _drain_upload(done_ul)

            if shutdown_event.is_set():
                raise _ExecutorShuttingDown("上传执行器正在回收")
            try:
                upload_fut = upload_executor.submit(  # type: ignore[union-attr]
                    uploader.upload,
                    task.r2_key,
                    out_payload,
                    int(args.upload_retries),
                    "image/webp",
                )
            except RuntimeError as exc:
                if _is_executor_shutdown_error(exc):
                    raise _ExecutorShuttingDown("上传执行器已关闭") from exc
                raise
            upload_futures[upload_fut] = upload_ctx

    # --- 内部：消费上传完成结果 ---
    def _drain_upload(done_set: Set[Future]) -> None:
        nonlocal completed_count
        for fut in done_set:
            ctx = upload_futures.pop(fut)
            task: ImageTask = ctx["task"]
            try:
                success, upload_key, upload_error = fut.result()
            except Exception as exc:
                success, upload_key, upload_error = (
                    False, ctx["upload_key"], str(exc)
                )

            crop_logger.append({
                "time": now_iso(),
                "r2_key": task.r2_key,
                "post_id": task.post_id,
                "image_index": task.image_index,
                "image_id": task.custom_id,
                "applied": ctx["applied_actual"],
                "steps": ctx["steps"],
                "crop_rect_norm": ctx["crop_rect_norm"],
                "reason": ctx["plan_reason"]
                if upload_error is None
                else f"{ctx['plan_reason']}; 上传失败: {upload_error}",
                "score": ctx["score"],
                "confidence": ctx["confidence"],
                "upload_key": upload_key,
            })

            if success:
                stats.add(uploaded=1)
                completed_count += 1
                success_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "upload_key": upload_key,
                    "bytes": len(ctx["payload"]),
                    "cropped": ctx["applied_actual"],
                })
                state_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "upload_key": upload_key,
                })
                with state_lock:
                    uploaded_state.add(task.r2_key)
            else:
                stats.add(failed=1)
                completed_count += 1
                failed_logger.append({
                    "time": now_iso(),
                    "r2_key": task.r2_key,
                    "post_id": task.post_id,
                    "image_index": task.image_index,
                    "image_id": task.custom_id,
                    "stage": "upload",
                    "error": upload_error or "上传失败",
                    "upload_key": upload_key,
                })

            _maybe_log_progress()

    def _maybe_log_progress() -> None:
        nonlocal last_progress_time
        now = time.monotonic()
        if (
            completed_count % progress_interval == 0
            or completed_count == total_images
            or now - last_progress_time >= progress_time_interval
        ):
            _, ul, fail, skip = stats.snapshot()
            logging.info(
                "进度: %d/%d 完成, 上传成功=%d 失败=%d 跳过=%d",
                completed_count, total_images, ul, fail, skip,
            )
            last_progress_time = now

    # --- 初始化 GC ---
    try:
        for child in multiprocessing.active_children():
            try:
                child.join(timeout=0)
            except Exception:
                pass
    except Exception:
        pass
    gc.collect()

    def _on_signal(signum: int, _frame: Any) -> None:
        shutdown_event.set()
        logging.warning("收到信号 %d，准备优雅退出...", signum)

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    download_executor: Optional[ThreadPoolExecutor] = None
    upload_executor: Optional[ThreadPoolExecutor] = None
    process_executor: Optional[ProcessPoolExecutor] = None

    try:
        download_executor = ThreadPoolExecutor(max_workers=download_workers)
        upload_executor = ThreadPoolExecutor(max_workers=upload_workers)
        if not args.dry_run:
            process_executor = ProcessPoolExecutor(max_workers=process_workers)

        task_iter = iter(all_tasks)
        tasks_exhausted = False

        while True:
            # --- 填充下载队列 ---
            if not tasks_exhausted and not shutdown_event.is_set():
                while len(pending_downloads) < download_max_inflight:
                    task = next(task_iter, None)
                    if task is None:
                        tasks_exhausted = True
                        break

                    # 检查历史状态
                    if not args.force:
                        with state_lock:
                            already = task.r2_key in uploaded_state
                        if already:
                            stats.add(skipped=1)
                            completed_count += 1
                            _maybe_log_progress()
                            continue

                    if args.dry_run:
                        # dry-run：跳过真实下载，直接计数
                        stats.add(uploaded=1)
                        completed_count += 1
                        _maybe_log_progress()
                        continue

                    url = f"{base_url}/{task.r2_key}"
                    try:
                        fut = download_executor.submit(
                            download_client.download, url
                        )
                    except RuntimeError as exc:
                        if _is_executor_shutdown_error(exc):
                            raise _ExecutorShuttingDown("下载执行器已关闭") from exc
                        raise
                    pending_downloads[fut] = task

            # --- 检查终止条件 ---
            if (
                tasks_exhausted
                and not pending_downloads
                and not proc_futures
                and not upload_futures
            ):
                break

            all_waiting = (
                list(pending_downloads)
                + list(proc_futures)
                + list(upload_futures)
            )
            if not all_waiting:
                # tasks_exhausted=False 但队列均空（例如全部跳过），继续填充
                continue

            done, _ = wait(all_waiting, return_when=FIRST_COMPLETED)

            # --- 消费下载结果 ---
            done_dl = [f for f in done if f in pending_downloads]
            for fut in done_dl:
                task = pending_downloads.pop(fut)
                url = f"{base_url}/{task.r2_key}"
                try:
                    payload, download_error = fut.result()
                except Exception as exc:
                    payload, download_error = None, str(exc)

                if payload is None:
                    stats.add(failed=1)
                    completed_count += 1
                    failed_logger.append({
                        "time": now_iso(),
                        "r2_key": task.r2_key,
                        "post_id": task.post_id,
                        "image_index": task.image_index,
                        "image_id": task.custom_id,
                        "stage": "download",
                        "error": f"下载失败: {url}, 错误: {download_error}",
                    })
                    crop_logger.append({
                        "time": now_iso(),
                        "r2_key": task.r2_key,
                        "post_id": task.post_id,
                        "image_index": task.image_index,
                        "image_id": task.custom_id,
                        "applied": False,
                        "steps": [],
                        "crop_rect_norm": None,
                        "reason": "下载失败，无法处理",
                        "score": 0.0,
                        "confidence": "low",
                        "upload_key": uploader.make_key(task.r2_key),
                    })
                    _maybe_log_progress()
                    continue

                try:
                    with Image.open(io.BytesIO(payload)) as img:
                        width, height = img.size
                except Exception as exc:
                    stats.add(failed=1)
                    completed_count += 1
                    failed_logger.append({
                        "time": now_iso(),
                        "r2_key": task.r2_key,
                        "post_id": task.post_id,
                        "image_index": task.image_index,
                        "image_id": task.custom_id,
                        "stage": "decode",
                        "error": f"图片解码失败: {exc}",
                    })
                    _maybe_log_progress()
                    continue

                assert process_executor is not None
                _submit_crop(task, payload, width, height, process_executor)

            # --- 消费裁切结果 ---
            done_proc = [f for f in done if f in proc_futures]
            if done_proc:
                assert process_executor is not None
                _drain_proc(set(done_proc), process_executor)

            # --- 消费上传结果 ---
            done_ul = [f for f in done if f in upload_futures]
            if done_ul:
                _drain_upload(set(done_ul))

    except _ExecutorShuttingDown as exc:
        logging.warning("执行器回收，提前结束: %s", exc)
    except Exception:
        logging.exception("主流程出现异常")
    finally:
        shutdown_event.set()
        try:
            download_client.close()
        except Exception:
            logging.exception("关闭下载客户端失败")
        if download_executor is not None:
            download_executor.shutdown(wait=True)
        if upload_executor is not None:
            upload_executor.shutdown(wait=True)
        if process_executor is not None:
            process_executor.shutdown(wait=True)

    _, total_uploaded, total_failed, total_skipped = stats.snapshot()
    logging.info(
        "处理完成: 总任务=%d, 上传成功=%d, 失败=%d, 跳过=%d",
        total_images, total_uploaded, total_failed, total_skipped,
    )


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------

def main() -> None:
    args = parse_args()
    process_images(args)


if __name__ == "__main__":
    main()
