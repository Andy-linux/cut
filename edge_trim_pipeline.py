#!/usr/bin/env python3
"""边缘裁切后处理流水线：对 R2 key 列表中的每张图四周各裁切 2%，原 key 覆盖回传。

与 direct_crop_pipeline.py 的区别
---------------------------------
- 无需水印检测 CSV，无裁切策略推断
- 裁切规则固定：四周各裁切 trim_ratio（默认 2%）
- 上传 key 与原始 r2_key 完全一致（覆盖原文件），无额外前缀
- 适用于对已处理图片做边缘去噪/去黑边等后处理
"""

from __future__ import annotations

import argparse
import gc
import io
import json
import logging
import os
import random
import signal
import threading
import time
from concurrent.futures import (
    FIRST_COMPLETED,
    Future,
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

DEFAULT_TRIM_RATIO = 0.02  # 四周各裁切比例


# ---------------------------------------------------------------------------
# 环境变量 / 工具函数
# ---------------------------------------------------------------------------

def load_env_file() -> Optional[Path]:
    for env_path in ENV_PATH_CANDIDATES:
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=False)
            return env_path
    load_dotenv(override=False)
    return None


def get_env_str(name: str, default: Optional[str] = None) -> Optional[str]:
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


def backoff_sleep(base: float, attempt: int, jitter: float = 0.2) -> None:
    delay = max(0.0, base) * (2 ** attempt) + random.uniform(0.0, max(0.0, jitter))
    if delay > 0.0:
        time.sleep(delay)


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------

@dataclass
class ImageTask:
    """单张图处理任务。"""

    r2_key: str       # 原始 R2 object key，例如 cut/10012761/0.webp
    post_id: str
    image_index: str  # 保留原始字符串，避免歧义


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
    pass


def _is_executor_shutdown_error(exc: BaseException) -> bool:
    if not isinstance(exc, RuntimeError):
        return False
    return "cannot schedule new futures after shutdown" in str(exc).lower()


# ---------------------------------------------------------------------------
# 裁切 worker（在线程池中执行，PIL 操作本身释放 GIL）
# ---------------------------------------------------------------------------

def trim_encode_worker(task_dict: Dict[str, Any]) -> Dict[str, Any]:
    """对图片四周各裁切 trim_ratio，编码为 WebP 返回。"""
    image_bytes: bytes = task_dict["image_bytes"]
    trim_ratio: float = float(task_dict.get("trim_ratio", DEFAULT_TRIM_RATIO))
    webp_quality: int = int(task_dict.get("webp_quality", 90))
    webp_method: int = int(task_dict.get("webp_method", 6))

    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            img = ImageOps.exif_transpose(img)
            w, h = img.size

            left   = int(w * trim_ratio)
            top    = int(h * trim_ratio)
            right  = w - int(w * trim_ratio)
            bottom = h - int(h * trim_ratio)

            # 保证裁切后至少 1×1
            right  = max(right,  left + 1)
            bottom = max(bottom, top  + 1)

            cropped = img.crop((left, top, right, bottom))
            if cropped.mode != "RGB":
                cropped = cropped.convert("RGB")

            out_buf = io.BytesIO()
            cropped.save(
                out_buf, format="WEBP", quality=webp_quality, method=webp_method
            )
            return {
                "ok": True,
                "payload": out_buf.getvalue(),
                "orig_size": (w, h),
                "crop_box": (left, top, right, bottom),
                "error": None,
            }
    except Exception as exc:
        return {"ok": False, "payload": None, "orig_size": None, "crop_box": None, "error": str(exc)}


# ---------------------------------------------------------------------------
# 网络客户端
# ---------------------------------------------------------------------------

class DownloadClient:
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
        self.session.headers.update({"User-Agent": "wm-edge-trim/1.0"})

    def close(self) -> None:
        self.session.close()

    def download(self, url: str) -> Tuple[Optional[bytes], Optional[str]]:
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


class R2OverwriteClient:
    """R2 覆盖上传客户端（上传 key 与原始 r2_key 完全一致）。"""

    def __init__(
        self,
        dry_run: bool,
        max_pool_connections: int,
        retry_base: float,
    ):
        self.dry_run = dry_run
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

        import boto3
        from botocore.client import Config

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

    def upload(
        self,
        r2_key: str,
        payload: bytes,
        retries: int,
        content_type: str = "image/webp",
    ) -> Tuple[bool, Optional[str]]:
        """上传到 R2（覆盖），返回 (success, error)。"""
        if self.dry_run:
            return True, None

        if self._uploader is None:
            return False, "上传器未初始化"

        client = self._uploader["client"]
        bucket = self._uploader["bucket"]
        last_error: Optional[str] = None
        max_attempts = 1 + max(0, retries)
        for attempt in range(max_attempts):
            try:
                client.put_object(
                    Bucket=bucket,
                    Key=r2_key,
                    Body=payload,
                    ContentType=content_type,
                )
                return True, None
            except Exception as exc:
                last_error = str(exc)
                if attempt + 1 < max_attempts:
                    logging.warning(
                        "上传重试: key=%s attempt=%d/%d error=%s",
                        r2_key, attempt + 1, max_attempts, last_error,
                    )
                    backoff_sleep(self.retry_base, attempt)
        logging.error("上传失败: %s 错误: %s", r2_key, last_error)
        return False, last_error


# ---------------------------------------------------------------------------
# 数据加载
# ---------------------------------------------------------------------------

def parse_r2_key(r2_key: str) -> Optional[Tuple[str, str]]:
    """解析 r2_key，返回 (post_id, image_index_str)。
    
    支持格式：
      post_id/image_index.webp
      prefix/post_id/image_index.webp  （取最后两段）
    """
    r2_key = r2_key.strip()
    if not r2_key:
        return None
    stem = r2_key[:-5] if r2_key.endswith(".webp") else r2_key
    parts = stem.rsplit("/", 2)
    if len(parts) < 2:
        return None
    post_id = parts[-2]
    image_index = parts[-1]
    if not post_id or not image_index:
        return None
    return post_id, image_index


def load_r2_keys(path: str) -> List[str]:
    keys: List[str] = []
    with open(path, "r", encoding="utf-8") as fp:
        for line in fp:
            key = line.strip()
            if key:
                keys.append(key)
    return keys


def load_uploaded_state(state_file: str) -> Set[str]:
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
    loaded_env_path = load_env_file()

    parser = argparse.ArgumentParser(
        description="边缘裁切后处理：对 R2 key 列表中的每张图四周各裁切固定比例，原 key 覆盖回传"
    )

    try:
        default_download_connect_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_CONNECT_TIMEOUT", 2.0
        )
        default_download_read_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_READ_TIMEOUT",
            get_env_float("POST_CROP_DOWNLOAD_TIMEOUT", 12.0),
        )
        default_download_retries    = get_env_int("POST_CROP_DOWNLOAD_RETRIES", 4)
        default_upload_retries      = get_env_int("POST_CROP_UPLOAD_RETRIES", 4)
        default_download_workers    = get_env_int("POST_CROP_DOWNLOAD_WORKERS", 64)
        default_upload_workers      = get_env_int("POST_CROP_UPLOAD_WORKERS", 64)
        default_download_max_inflight = get_env_int("POST_CROP_DOWNLOAD_MAX_INFLIGHT", 2048)
        default_upload_max_inflight   = get_env_int("POST_CROP_UPLOAD_MAX_INFLIGHT", 2048)
        default_http_pool_connections = get_env_int(
            "POST_CROP_HTTP_POOL_CONNECTIONS", default_download_workers
        )
        default_http_adapter_retries  = get_env_int("POST_CROP_HTTP_ADAPTER_RETRIES", 0)
        default_download_retry_base   = get_env_float("POST_CROP_DOWNLOAD_RETRY_BASE", 0.2)
        default_upload_retry_base     = get_env_float("POST_CROP_UPLOAD_RETRY_BASE", 0.2)
        default_r2_pool_connections   = get_env_int(
            "POST_CROP_R2_MAX_POOL_CONNECTIONS", default_upload_workers
        )
        default_max_images = get_env_int("EDGE_TRIM_MAX_IMAGES", 0)
    except ValueError as exc:
        parser.error(str(exc))

    # --- 必填 ---
    parser.add_argument(
        "--r2-keys",
        default=get_env_str("EDGE_TRIM_R2_KEYS") or get_env_str("DIRECT_CROP_R2_KEYS"),
        help="R2 key 列表文件（每行一个 key，格式 [prefix/]post_id/image_index.webp）",
    )

    # --- 下载 URL ---
    parser.add_argument(
        "--base-url",
        default=get_env_str(
            "EDGE_TRIM_BASE_URL",
            get_env_str("DIRECT_CROP_BASE_URL", "https://porn-channel-data.mikolab.bid"),
        ),
        help="下载基础 URL，最终下载地址为 {base_url}/{r2_key}",
    )

    # --- 裁切参数 ---
    parser.add_argument(
        "--trim-ratio",
        type=float,
        default=float(get_env_str("EDGE_TRIM_RATIO", "") or DEFAULT_TRIM_RATIO),
        help=f"四周各裁切比例，默认 {DEFAULT_TRIM_RATIO}（即 2%%）",
    )

    # --- 控制 ---
    parser.add_argument(
        "--max-images",
        type=int,
        default=default_max_images,
        help="最多处理多少张图，0 表示不限制",
    )
    parser.add_argument("--dry-run", action="store_true", help="仅打印计划，不下载不上传")
    parser.add_argument("--force", action="store_true", help="忽略历史状态，强制重传")
    parser.add_argument("--verbose", action="store_true", help="输出详细日志")

    # --- 网络与重试 ---
    parser.add_argument("--download-connect-timeout", type=float, default=default_download_connect_timeout)
    parser.add_argument("--download-read-timeout",    type=float, default=default_download_read_timeout)
    parser.add_argument("--download-retries",         type=int,   default=default_download_retries)
    parser.add_argument("--upload-retries",           type=int,   default=default_upload_retries)
    parser.add_argument("--download-retry-base",      type=float, default=default_download_retry_base)
    parser.add_argument("--upload-retry-base",        type=float, default=default_upload_retry_base)
    parser.add_argument("--http-pool-connections",    type=int,   default=default_http_pool_connections)
    parser.add_argument("--http-adapter-retries",     type=int,   default=default_http_adapter_retries)

    # --- 并发 ---
    parser.add_argument("--download-workers",      type=int, default=default_download_workers)
    parser.add_argument("--upload-workers",        type=int, default=default_upload_workers)
    parser.add_argument("--download-max-inflight", type=int, default=default_download_max_inflight)
    parser.add_argument("--upload-max-inflight",   type=int, default=default_upload_max_inflight)
    parser.add_argument("--r2-max-pool-connections", type=int, default=default_r2_pool_connections)

    # --- 日志 / 状态 ---
    parser.add_argument(
        "--state-file",
        default=get_env_str(
            "EDGE_TRIM_STATE_FILE", "output/state/edge_trim_uploaded_state.jsonl"
        ),
    )
    parser.add_argument(
        "--success-log",
        default=get_env_str(
            "EDGE_TRIM_SUCCESS_LOG", "output/logs/edge_trim_success.jsonl"
        ),
    )
    parser.add_argument(
        "--failed-log",
        default=get_env_str(
            "EDGE_TRIM_FAILED_LOG", "output/logs/edge_trim_failed.jsonl"
        ),
    )

    args = parser.parse_args()

    if not args.r2_keys:
        parser.error("缺少 --r2-keys 或环境变量 EDGE_TRIM_R2_KEYS / DIRECT_CROP_R2_KEYS")
    if not (0.0 < args.trim_ratio < 0.5):
        parser.error(f"--trim-ratio 必须在 (0, 0.5) 范围内，当前值: {args.trim_ratio}")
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
    level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")

    loaded_env_path = str(getattr(args, "_loaded_env_path", "")).strip()
    if loaded_env_path:
        logging.info("已加载环境配置: %s", loaded_env_path)

    logging.info(
        "启动: dry_run=%s force=%s max_images=%d trim_ratio=%.4f",
        args.dry_run, args.force, int(args.max_images), args.trim_ratio,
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
            logging.debug("无法解析 r2_key: %s", r2_key)
            continue
        post_id, image_index = parsed
        all_tasks.append(
            ImageTask(r2_key=r2_key, post_id=post_id, image_index=image_index)
        )

    if skipped_parse > 0:
        logging.warning("无法解析的 r2_key: %d 条，已跳过", skipped_parse)

    if args.max_images > 0:
        all_tasks = all_tasks[: args.max_images]

    logging.info("有效任务数: %d", len(all_tasks))
    if not all_tasks:
        logging.warning("无可处理任务，退出")
        return

    # --- 加载历史状态 ---
    uploaded_state: Set[str] = set()
    if args.force:
        logging.info("已启用 --force：忽略历史状态")
    else:
        uploaded_state = load_uploaded_state(args.state_file)
        logging.info("已加载历史成功状态: %d 条", len(uploaded_state))

    # --- 日志器 ---
    success_logger = JsonlAppendLogger(args.success_log)
    failed_logger  = JsonlAppendLogger(args.failed_log)
    state_logger   = JsonlAppendLogger(args.state_file)
    state_lock     = threading.Lock()
    stats          = ThreadSafeStats()

    # --- 并发参数 ---
    download_workers      = max(1, int(args.download_workers))
    upload_workers        = max(1, int(args.upload_workers))
    download_max_inflight = max(download_workers, int(args.download_max_inflight))
    upload_max_inflight   = max(upload_workers,   int(args.upload_max_inflight))

    logging.info(
        "并发配置: download=%d upload=%d inflight(dl/ul)=%d/%d",
        download_workers, upload_workers,
        download_max_inflight, upload_max_inflight,
    )

    uploader = R2OverwriteClient(
        dry_run=args.dry_run,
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

    base_url = args.base_url.rstrip("/")
    trim_ratio = float(args.trim_ratio)
    total_images = len(all_tasks)
    progress_interval = max(100, min(total_images // 20, 5000))
    progress_time_interval = 30.0

    pending_downloads: Dict[Future, ImageTask] = {}
    upload_futures: Dict[Future, Dict[str, Any]] = {}

    completed_count = 0
    last_progress_time = time.monotonic()
    shutdown_event = threading.Event()

    # --- 内部：消费上传结果 ---
    def _drain_upload(done_set: Set[Future]) -> None:
        nonlocal completed_count
        for fut in done_set:
            ctx = upload_futures.pop(fut)
            task: ImageTask = ctx["task"]
            try:
                success, upload_error = fut.result()
            except Exception as exc:
                success, upload_error = False, str(exc)

            if success:
                stats.add(uploaded=1)
                completed_count += 1
                success_logger.append({
                    "time":        now_iso(),
                    "r2_key":      task.r2_key,
                    "post_id":     task.post_id,
                    "image_index": task.image_index,
                    "bytes":       len(ctx["payload"]),
                    "orig_size":   ctx["orig_size"],
                    "crop_box":    ctx["crop_box"],
                    "trim_ratio":  trim_ratio,
                })
                state_logger.append({
                    "time":        now_iso(),
                    "r2_key":      task.r2_key,
                    "post_id":     task.post_id,
                    "image_index": task.image_index,
                })
                with state_lock:
                    uploaded_state.add(task.r2_key)
            else:
                stats.add(failed=1)
                completed_count += 1
                failed_logger.append({
                    "time":        now_iso(),
                    "r2_key":      task.r2_key,
                    "post_id":     task.post_id,
                    "image_index": task.image_index,
                    "stage":       "upload",
                    "error":       upload_error or "上传失败",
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

    gc.collect()

    def _on_signal(signum: int, _frame: Any) -> None:
        shutdown_event.set()
        logging.warning("收到信号 %d，准备优雅退出...", signum)

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    download_executor: Optional[ThreadPoolExecutor] = None
    upload_executor:   Optional[ThreadPoolExecutor] = None

    try:
        download_executor = ThreadPoolExecutor(max_workers=download_workers)
        upload_executor   = ThreadPoolExecutor(max_workers=upload_workers)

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
                        stats.add(uploaded=1)
                        completed_count += 1
                        _maybe_log_progress()
                        continue

                    url = f"{base_url}/{task.r2_key}"
                    try:
                        fut = download_executor.submit(download_client.download, url)
                    except RuntimeError as exc:
                        if _is_executor_shutdown_error(exc):
                            raise _ExecutorShuttingDown("下载执行器已关闭") from exc
                        raise
                    pending_downloads[fut] = task

            # --- 检查终止条件 ---
            if tasks_exhausted and not pending_downloads and not upload_futures:
                break

            all_waiting = list(pending_downloads) + list(upload_futures)
            if not all_waiting:
                continue

            done, _ = wait(all_waiting, return_when=FIRST_COMPLETED)

            # --- 消费下载结果，裁切并提交上传 ---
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
                        "time":        now_iso(),
                        "r2_key":      task.r2_key,
                        "post_id":     task.post_id,
                        "image_index": task.image_index,
                        "stage":       "download",
                        "error":       f"下载失败: {url}, 错误: {download_error}",
                    })
                    _maybe_log_progress()
                    continue

                # 裁切（在上传线程池中执行，避免额外进程池开销）
                trim_result = trim_encode_worker({
                    "image_bytes": payload,
                    "trim_ratio":  trim_ratio,
                    "webp_quality": 90,
                    "webp_method":  6,
                })

                if not bool(trim_result.get("ok")):
                    stats.add(failed=1)
                    completed_count += 1
                    failed_logger.append({
                        "time":        now_iso(),
                        "r2_key":      task.r2_key,
                        "post_id":     task.post_id,
                        "image_index": task.image_index,
                        "stage":       "crop",
                        "error":       str(trim_result.get("error") or "裁切失败"),
                    })
                    _maybe_log_progress()
                    continue

                out_payload = trim_result["payload"]

                # 背压：上传队列满时阻塞等待
                while len(upload_futures) >= upload_max_inflight:
                    done_ul, _ = wait(list(upload_futures.keys()), return_when=FIRST_COMPLETED)
                    _drain_upload(set(done_ul))

                if shutdown_event.is_set():
                    raise _ExecutorShuttingDown("上传执行器正在回收")

                upload_ctx: Dict[str, Any] = {
                    "task":      task,
                    "payload":   out_payload,
                    "orig_size": trim_result["orig_size"],
                    "crop_box":  trim_result["crop_box"],
                }
                try:
                    upload_fut = upload_executor.submit(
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
