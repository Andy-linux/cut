#!/usr/bin/env python3
"""基于水印检测结果执行 post 级统一裁切并回传 R2。"""

import argparse
import ast
import csv
import gc
import hashlib
import io
import json
import logging
import math
import multiprocessing
import os
import random
import re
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
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple, cast

import pandas as pd
import requests
from PIL import Image, ImageOps
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter

try:
    from cut.wm_crop_policy import (
        BBoxNorm,
        CropConfig,
        ImageMeta,
        KeepBoxNorm,
        SampleDetection,
        infer_post_policy,
    )
except ModuleNotFoundError:
    from wm_crop_policy import (  # type: ignore
        BBoxNorm,
        CropConfig,
        ImageMeta,
        KeepBoxNorm,
        SampleDetection,
        infer_post_policy,
    )


TRUE_VALUES = {"1", "t", "true", "y", "yes"}
FALSE_VALUES = {"0", "f", "false", "n", "no"}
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
R2_KEY_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=-]*$")
CUT_700W_POLICY_PRESET = "cut_700w"
RUN_FINGERPRINT_VERSION = "post_crop_run_v3"
OUTPUT_WEBP_QUALITY = 90
OUTPUT_WEBP_METHOD = 0


def load_env_file() -> Optional[Path]:
    """按优先级加载环境变量文件。"""
    for env_path in ENV_PATH_CANDIDATES:
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=False)
            return env_path
    load_dotenv(override=False)
    return None


def get_env_str(name: str, default: Optional[str] = None) -> Optional[str]:
    """读取环境变量字符串，空字符串视为未设置。"""
    value = os.getenv(name)
    if value is None:
        return default
    stripped = value.strip()
    if not stripped:
        return default
    return stripped


def get_env_int(name: str, default: int) -> int:
    """读取环境变量整数。"""
    value = get_env_str(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是整数，当前值: {value}") from exc


def get_env_float(name: str, default: float) -> float:
    """读取环境变量浮点数。"""
    value = get_env_str(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是浮点数，当前值: {value}") from exc


@dataclass
class DetectionRow:
    """单张检测图解析结果。"""

    post_id: str
    image_index: int
    has_watermark: bool
    bboxes: List[BBoxNorm]
    valid: bool = True
    error: Optional[str] = None


@dataclass(frozen=True)
class ImageRoute:
    """一张 canonical 图片的实际下载路由。"""

    post_id: str
    image_index: int
    image_name: str
    source_url: Optional[str]
    source_location: Optional[str]
    source_status: str
    source_is_valid: bool
    source_http_status: Optional[int]

    @property
    def is_available(self) -> bool:
        """实际 URL 是否为已确认 HTTP 200。"""
        return (
            bool(self.source_url)
            and self.source_url.startswith("https://")
            and self.source_status == "http_200"
            and self.source_is_valid
            and self.source_http_status == 200
        )


@dataclass(frozen=True)
class PostImageRoutes:
    """一个 post 的全部 canonical 图片路由。"""

    post_id: str
    images: Tuple[ImageRoute, ...]

    @property
    def missing_indices(self) -> Tuple[int, ...]:
        """返回没有已确认实际 URL 的原始图片索引。"""
        return tuple(
            image.image_index for image in self.images if not image.is_available
        )

    @property
    def is_complete(self) -> bool:
        """是否每张 canonical 图片都有实际 HTTP 200 URL。"""
        return bool(self.images) and not self.missing_indices


class JsonlAppendLogger:
    """线程安全的惰性持久 JSONL writer。"""

    def __init__(self, file_path: str, flush_every: int = 1):
        self.file_path = Path(file_path)
        self._lock = threading.Lock()
        self._flush_every = max(1, int(flush_every))
        self._pending_flush = 0
        self._fp: Optional[Any] = None
        if self.file_path.parent and not self.file_path.parent.exists():
            self.file_path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: Dict[str, Any]) -> None:
        """追加记录；按 flush_every 刷盘，避免逐条重复打开文件。"""
        with self._lock:
            if self._fp is None:
                self._fp = open(self.file_path, "a", encoding="utf-8")
            self._fp.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._pending_flush += 1
            if self._pending_flush >= self._flush_every:
                self._fp.flush()
                self._pending_flush = 0

    def close(self) -> None:
        """刷新并关闭 writer；未写入时不创建空文件。"""
        with self._lock:
            if self._fp is None:
                return
            self._fp.flush()
            self._fp.close()
            self._fp = None
            self._pending_flush = 0


class ThreadSafeStats:
    """线程安全全局统计。"""

    def __init__(self):
        self._lock = threading.Lock()
        self.posts = 0
        self.uploaded = 0
        self.failed = 0
        self.skipped = 0

    def add(
        self, posts: int = 0, uploaded: int = 0, failed: int = 0, skipped: int = 0
    ) -> None:
        """累加统计值。"""
        with self._lock:
            self.posts += posts
            self.uploaded += uploaded
            self.failed += failed
            self.skipped += skipped

    def snapshot(self) -> Tuple[int, int, int, int]:
        """读取统计快照。"""
        with self._lock:
            return self.posts, self.uploaded, self.failed, self.skipped


class _ExecutorShuttingDown(Exception):
    """内部控制流：执行器正在关闭，提前终止当前 post 处理。"""


def _is_executor_shutdown_error(exc: BaseException) -> bool:
    """判断是否为执行器关闭导致的提交失败。"""
    if not isinstance(exc, RuntimeError):
        return False
    return "cannot schedule new futures after shutdown" in str(exc).lower()


def preflight_exception_cleanup() -> None:
    """主循环前做一次异常态清理，兼容复用解释器场景。"""
    try:
        active_children = multiprocessing.active_children()
    except Exception:
        active_children = []

    terminated = 0
    for child in active_children:
        try:
            child.join(timeout=0)
            if child.is_alive():
                child.terminate()
                child.join(timeout=1.0)
                terminated += 1
        except Exception:
            continue

    gc.collect()

    if active_children:
        logging.warning(
            "预清理: 发现活跃子进程=%d, 已回收=%d",
            len(active_children),
            terminated,
        )
    else:
        logging.debug("预清理: 未发现活跃子进程")


def parse_args() -> argparse.Namespace:
    """解析命令行参数。"""
    loaded_env_path = load_env_file()

    parser = argparse.ArgumentParser(
        description="基于水印检测 CSV 执行 post 统一裁切并回传 R2"
    )

    try:
        default_max_posts = get_env_int("POST_CROP_MAX_POSTS", 0)
        legacy_download_timeout = get_env_float("POST_CROP_DOWNLOAD_TIMEOUT", 20.0)
        default_download_connect_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_CONNECT_TIMEOUT", 5.0
        )
        default_download_read_timeout = get_env_float(
            "POST_CROP_DOWNLOAD_READ_TIMEOUT", legacy_download_timeout
        )
        default_download_retries = get_env_int("POST_CROP_DOWNLOAD_RETRIES", 3)
        default_upload_retries = get_env_int("POST_CROP_UPLOAD_RETRIES", 3)
        default_download_workers = get_env_int("POST_CROP_DOWNLOAD_WORKERS", 128)
        default_process_workers = get_env_int(
            "POST_CROP_PROCESS_WORKERS", max(multiprocessing.cpu_count() - 2, 1)
        )
        default_upload_workers = get_env_int("POST_CROP_UPLOAD_WORKERS", 128)
        default_post_workers = get_env_int("POST_CROP_POST_WORKERS", 6)
        default_post_max_inflight = get_env_int(
            "POST_CROP_POST_MAX_INFLIGHT", max(1, default_post_workers * 2)
        )
        default_download_max_inflight = get_env_int(
            "POST_CROP_DOWNLOAD_MAX_INFLIGHT", 512
        )
        default_process_max_inflight = get_env_int(
            "POST_CROP_PROCESS_MAX_INFLIGHT", 256
        )
        default_upload_max_inflight = get_env_int("POST_CROP_UPLOAD_MAX_INFLIGHT", 512)
        default_http_pool_connections = get_env_int(
            "POST_CROP_HTTP_POOL_CONNECTIONS", default_download_workers
        )
        default_http_adapter_retries = get_env_int("POST_CROP_HTTP_ADAPTER_RETRIES", 0)
        default_download_retry_base = get_env_float(
            "POST_CROP_DOWNLOAD_RETRY_BASE", 0.5
        )
        default_upload_retry_base = get_env_float("POST_CROP_UPLOAD_RETRY_BASE", 0.5)
        default_r2_pool_connections = get_env_int(
            "POST_CROP_R2_MAX_POOL_CONNECTIONS", default_upload_workers
        )
        default_expected_completed_manifest_rows = get_env_int(
            "POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS", 0
        )
    except ValueError as exc:
        parser.error(str(exc))

    parser.add_argument(
        "--csv-path",
        default=get_env_str("POST_CROP_CSV_PATH"),
        help="检测 CSV 路径",
    )
    parser.add_argument(
        "--image-routes-parquet",
        default=get_env_str("POST_CROP_IMAGE_ROUTES_PARQUET"),
        help="逐图实际 R2 URL 路由 Parquet；设置后优先于 legacy metadata/URL 模板",
    )
    parser.add_argument(
        "--completed-manifest-parquet",
        default=get_env_str("POST_CROP_COMPLETED_MANIFEST_PARQUET"),
        help="已回传旧输出权威清单；清单内同 key 对象始终保留且不覆盖",
    )
    parser.add_argument(
        "--expected-completed-manifest-sha256",
        default=get_env_str("POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256"),
        help="操作者独立确认的旧完成清单 SHA-256",
    )
    parser.add_argument(
        "--expected-completed-manifest-rows",
        type=int,
        default=default_expected_completed_manifest_rows,
        help="操作者独立确认的旧完成清单行数",
    )
    parser.add_argument(
        "--metadata-parquet",
        default=get_env_str("POST_CROP_METADATA_PARQUET"),
        help="post 元数据 parquet 路径",
    )
    parser.add_argument(
        "--base-url-template",
        default=get_env_str("POST_CROP_DOWNLOAD_URL_TEMPLATE")
        or get_env_str("POST_CROP_BASE_URL_TEMPLATE"),
        help="图片 URL 模板",
    )
    parser.add_argument(
        "--max-posts",
        type=int,
        default=default_max_posts,
        help="最多处理多少个 post，0 表示不限制",
    )
    parser.add_argument(
        "--policy-preset",
        choices=[CUT_700W_POLICY_PRESET],
        default=get_env_str("POST_CROP_POLICY_PRESET", CUT_700W_POLICY_PRESET),
        help="裁切策略预设；cut_700w 固定上9%%/下15%%/左10%%/右10%%",
    )
    parser.add_argument(
        "--run-id",
        default=get_env_str("POST_CROP_RUN_ID"),
        help="当前输入批次的稳定标识；非 dry-run 必填并写入状态指纹",
    )
    parser.add_argument(
        "--post-id", action="append", default=[], help="仅处理指定 post_id，可重复传入"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="仅打印计划，不下载不上传"
    )
    parser.add_argument(
        "--download-connect-timeout",
        type=float,
        default=default_download_connect_timeout,
        help="下载连接超时秒数",
    )
    parser.add_argument(
        "--download-read-timeout",
        type=float,
        default=default_download_read_timeout,
        help="下载读取超时秒数",
    )
    parser.add_argument(
        "--download-retries",
        type=int,
        default=default_download_retries,
        help="下载重试次数（不含首次尝试）",
    )
    parser.add_argument(
        "--upload-retries",
        type=int,
        default=default_upload_retries,
        help="上传重试次数（不含首次尝试）",
    )
    parser.add_argument(
        "--download-workers",
        type=int,
        default=default_download_workers,
        help="下载线程数",
    )
    parser.add_argument(
        "--process-workers",
        type=int,
        default=default_process_workers,
        help="裁切进程数",
    )
    parser.add_argument(
        "--upload-workers", type=int, default=default_upload_workers, help="上传线程数"
    )
    parser.add_argument(
        "--post-workers",
        type=int,
        default=default_post_workers,
        help="并行处理 post 数",
    )
    parser.add_argument(
        "--post-max-inflight",
        type=int,
        default=default_post_max_inflight,
        help="post 任务全局最大在途 Future 数，防止一次提交全部 post",
    )
    parser.add_argument(
        "--download-max-inflight",
        type=int,
        default=default_download_max_inflight,
        help="下载阶段最大在途任务数",
    )
    parser.add_argument(
        "--process-max-inflight",
        type=int,
        default=default_process_max_inflight,
        help="裁切阶段最大在途任务数",
    )
    parser.add_argument(
        "--upload-max-inflight",
        type=int,
        default=default_upload_max_inflight,
        help="上传阶段最大在途任务数",
    )
    parser.add_argument(
        "--http-pool-connections",
        type=int,
        default=default_http_pool_connections,
        help="下载连接池大小",
    )
    parser.add_argument(
        "--http-adapter-retries",
        type=int,
        default=default_http_adapter_retries,
        help="requests 连接层重试次数",
    )
    parser.add_argument(
        "--download-retry-base",
        type=float,
        default=default_download_retry_base,
        help="下载指数退避基础秒数",
    )
    parser.add_argument(
        "--upload-retry-base",
        type=float,
        default=default_upload_retry_base,
        help="上传指数退避基础秒数",
    )
    parser.add_argument(
        "--r2-max-pool-connections",
        type=int,
        default=default_r2_pool_connections,
        help="R2 连接池大小",
    )
    parser.add_argument(
        "--r2-prefix",
        default=get_env_str("POST_CROP_UPLOAD_KEY_PREFIX")
        or get_env_str("POST_CROP_R2_PREFIX", "cut"),
        help="R2 对象前缀",
    )
    parser.add_argument(
        "--expected-r2-bucket",
        default=get_env_str("POST_CROP_EXPECTED_R2_BUCKET"),
        help="生产上传前独立确认的目标 bucket；非 dry-run 必填",
    )
    parser.add_argument(
        "--expected-r2-endpoint",
        default=get_env_str("POST_CROP_EXPECTED_R2_ENDPOINT"),
        help="生产上传前独立确认的 R2 endpoint；非 dry-run 必填",
    )
    parser.add_argument(
        "--expected-r2-prefix",
        default=get_env_str("POST_CROP_EXPECTED_R2_PREFIX"),
        help="生产上传前独立确认的对象前缀；非 dry-run 必填",
    )
    parser.add_argument(
        "--state-file",
        default=get_env_str("POST_CROP_STATE_FILE", "post_crop_uploaded_state.jsonl"),
        help="成功上传状态文件 JSONL",
    )
    parser.add_argument(
        "--success-log",
        default=get_env_str("POST_CROP_SUCCESS_LOG", "post_crop_success.jsonl"),
        help="成功日志 JSONL",
    )
    parser.add_argument(
        "--failed-log",
        default=get_env_str("POST_CROP_FAILED_LOG", "post_crop_failed.jsonl"),
        help="失败日志 JSONL",
    )
    parser.add_argument(
        "--crop-log",
        default=get_env_str("POST_CROP_CROP_LOG", "post_crop_croplog.jsonl"),
        help="裁切信息日志 JSONL",
    )
    parser.add_argument(
        "--adopt-legacy-state",
        action="store_true",
        help="显式采用缺少目标或 run 身份的旧状态；仅在核验同目标、同批次后使用",
    )
    parser.add_argument("--force", action="store_true", help="忽略历史状态，强制重传")
    parser.add_argument("--verbose", action="store_true", help="输出更详细日志")

    args = parser.parse_args()

    if args.force and args.adopt_legacy_state:
        parser.error("--force 与 --adopt-legacy-state 不能同时使用")

    completed_manifest_values = {
        "POST_CROP_COMPLETED_MANIFEST_PARQUET": args.completed_manifest_parquet,
        "POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256": (
            args.expected_completed_manifest_sha256
        ),
        "POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS": (
            args.expected_completed_manifest_rows
        ),
    }
    if any(completed_manifest_values.values()) and not all(
        completed_manifest_values.values()
    ):
        missing_completed_values = [
            name for name, value in completed_manifest_values.items() if not value
        ]
        parser.error(
            "旧完成清单必须同时提供路径、SHA-256 和行数，缺少: "
            + ", ".join(missing_completed_values)
        )
    if args.completed_manifest_parquet:
        if re.fullmatch(
            r"[0-9a-fA-F]{64}",
            str(args.expected_completed_manifest_sha256 or ""),
        ) is None:
            parser.error("POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256 格式无效")
        if int(args.expected_completed_manifest_rows) <= 0:
            parser.error("POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS 必须大于 0")

    required_values = {"csv_path": "POST_CROP_CSV_PATH"}
    missing_required = [
        env_name
        for attr, env_name in required_values.items()
        if not getattr(args, attr)
    ]
    if missing_required:
        parser.error(
            "缺少必要配置，请通过参数或 env 文件提供: " + ", ".join(missing_required)
        )
    if not args.image_routes_parquet:
        missing_legacy_source = []
        if not args.metadata_parquet:
            missing_legacy_source.append("POST_CROP_METADATA_PARQUET")
        if not args.base_url_template:
            missing_legacy_source.append(
                "POST_CROP_DOWNLOAD_URL_TEMPLATE(或 POST_CROP_BASE_URL_TEMPLATE)"
            )
        if missing_legacy_source:
            parser.error(
                "未提供 POST_CROP_IMAGE_ROUTES_PARQUET，legacy 模式缺少: "
                + ", ".join(missing_legacy_source)
            )

    if not args.dry_run:
        if not args.run_id:
            parser.error("缺少批次配置: POST_CROP_RUN_ID")
        missing_r2 = [key for key in REQUIRED_R2_ENV_KEYS if not get_env_str(key)]
        if missing_r2:
            parser.error("缺少 R2 环境变量: " + ", ".join(missing_r2))
        missing_confirmations = []
        if not args.expected_r2_bucket:
            missing_confirmations.append("POST_CROP_EXPECTED_R2_BUCKET")
        if not args.expected_r2_endpoint:
            missing_confirmations.append("POST_CROP_EXPECTED_R2_ENDPOINT")
        if not args.expected_r2_prefix:
            missing_confirmations.append("POST_CROP_EXPECTED_R2_PREFIX")
        if missing_confirmations:
            parser.error("缺少 R2 目标确认配置: " + ", ".join(missing_confirmations))

    try:
        args.r2_prefix = validate_r2_prefix(args.r2_prefix)
        if not args.dry_run:
            account_id = get_env_str("R2_ACCOUNT_ID", "") or ""
            actual_endpoint = get_env_str("R2_ENDPOINT") or (
                f"https://{account_id}.r2.cloudflarestorage.com"
            )
            validate_endpoint_confirmation(
                actual_endpoint,
                args.expected_r2_endpoint,
            )
            validate_destination_confirmation(
                get_env_str("R2_BUCKET", "") or "",
                args.r2_prefix,
                args.expected_r2_bucket,
                args.expected_r2_prefix,
            )
    except ValueError as exc:
        parser.error(str(exc))

    setattr(args, "_loaded_env_path", str(loaded_env_path) if loaded_env_path else "")
    return args


def parse_bool(value: object) -> bool:
    """严格解析布尔值，未知文本不得静默降级为 False。"""
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in TRUE_VALUES:
        return True
    if text in FALSE_VALUES:
        return False
    raise ValueError(f"无法解析布尔值: {value!r}")


def parse_custom_id(custom_id: str) -> Optional[Tuple[str, int]]:
    """解析 custom_id 为 (post_id, image_index)。"""
    if not custom_id:
        return None
    if "_" not in custom_id:
        return None
    post_id, index_str = custom_id.rsplit("_", 1)
    try:
        image_index = int(index_str)
    except ValueError:
        return None
    return post_id, image_index


def parse_bboxes(raw_value: object) -> List[BBoxNorm]:
    """严格解析 bbox 列表；只有显式空列表表示无框。"""
    if raw_value is None:
        raise ValueError("bbox 不能为空，若无框请显式传 []")

    if isinstance(raw_value, list):
        parsed = raw_value
    else:
        text = str(raw_value).strip()
        if not text:
            raise ValueError("bbox 不能为空，若无框请显式传 []")
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            try:
                parsed = ast.literal_eval(text)
            except (ValueError, SyntaxError) as exc:
                raise ValueError(f"bbox 不是合法列表: {raw_value!r}") from exc

    if not isinstance(parsed, list):
        raise ValueError(f"bbox 必须是列表: {raw_value!r}")

    bboxes: List[BBoxNorm] = []
    for item in parsed:
        if not isinstance(item, list) or len(item) < 4:
            raise ValueError(f"bbox 子项必须至少包含四个坐标: {item!r}")
        try:
            y1 = float(item[0])
            x1 = float(item[1])
            y2 = float(item[2])
            x2 = float(item[3])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"bbox 坐标不是数值: {item!r}") from exc
        if not all(math.isfinite(value) for value in (y1, x1, y2, x2)):
            raise ValueError(f"bbox 坐标必须是有限数值: {item!r}")

        ymin = min(max(y1, 0.0), 1.0)
        xmin = min(max(x1, 0.0), 1.0)
        ymax = min(max(y2, 0.0), 1.0)
        xmax = min(max(x2, 0.0), 1.0)
        if ymax <= ymin or xmax <= xmin:
            raise ValueError(f"bbox 裁到 [0,1] 后面积无效: {item!r}")
        bboxes.append(BBoxNorm(ymin=ymin, xmin=xmin, ymax=ymax, xmax=xmax, score=1.0))

    return bboxes


def find_first_column(columns: List[str], candidates: List[str]) -> Optional[str]:
    """从候选列名中找到第一个存在列。"""
    lower_map = {c.lower(): c for c in columns}
    for candidate in candidates:
        found = lower_map.get(candidate.lower())
        if found:
            return found
    return None


def load_detection_samples(
    csv_path: str, post_filter: Optional[Set[str]] = None
) -> Dict[str, Dict[int, DetectionRow]]:
    """加载检测 CSV，仅保留 0/1 号样本图的检测信息。"""
    result: Dict[str, Dict[int, DetectionRow]] = {}
    skipped_invalid_custom_id = 0
    quarantined_invalid_detection = 0
    with open(csv_path, "r", encoding="utf-8", newline="") as fp:
        reader = csv.DictReader(fp)
        for row in reader:
            parsed = parse_custom_id(str(row.get("custom_id", "")).strip())
            if parsed is None:
                skipped_invalid_custom_id += 1
                continue

            post_id, image_index = parsed
            if image_index not in (0, 1):
                continue
            if post_filter and post_id not in post_filter:
                continue

            post_rows = result.setdefault(post_id, {})
            try:
                has_watermark = parse_bool(row.get("has_watermark"))
                bboxes = parse_bboxes(row.get("bboxes"))
                if has_watermark and not bboxes:
                    raise ValueError("标记有水印但无有效 bbox")
                if not has_watermark and bboxes:
                    raise ValueError("标记无水印但包含 bbox")
                detection_row = DetectionRow(
                    post_id=post_id,
                    image_index=image_index,
                    has_watermark=has_watermark,
                    bboxes=bboxes,
                )
            except ValueError as exc:
                quarantined_invalid_detection += 1
                detection_row = DetectionRow(
                    post_id=post_id,
                    image_index=image_index,
                    has_watermark=False,
                    bboxes=[],
                    valid=False,
                    error=str(exc)[:500],
                )
            existing = post_rows.get(image_index)
            if existing is not None and existing != detection_row:
                raise ValueError(
                    "检测 CSV 存在冲突重复行: "
                    f"custom_id={post_id}_{image_index}"
                )
            post_rows[image_index] = detection_row
    if skipped_invalid_custom_id > 0:
        logging.warning(
            "检测 CSV 中有 %d 行 custom_id 非法，已跳过", skipped_invalid_custom_id
        )
    if quarantined_invalid_detection > 0:
        logging.warning(
            "检测 CSV 中有 %d 行检测结果无效，已保留并在 post 级隔离",
            quarantined_invalid_detection,
        )
    return result


def load_download_counts(parquet_path: str) -> Dict[str, int]:
    """从 parquet 读取 post 的 downloaded_count。"""
    try:
        import pyarrow.dataset as parquet_dataset
    except Exception as exc:
        raise RuntimeError(f"读取 parquet schema 需要 pyarrow: {exc}") from exc

    columns = list(parquet_dataset.dataset(parquet_path, format="parquet").schema.names)
    post_col = find_first_column(columns, ["post_id", "id", "postid"])
    count_col = find_first_column(
        columns, ["downloaded_count", "download_count"]
    )
    if post_col is None or count_col is None:
        raise ValueError(
            "parquet 缺少 post_id/id 或 downloaded_count/download_count 列"
        )

    df = pd.read_parquet(parquet_path, columns=[post_col, count_col])
    sub = df[[post_col, count_col]].copy()
    counts: Dict[str, int] = {}
    for _, row in sub.iterrows():
        post_value = row[post_col]
        count_value = row[count_col]
        if bool(pd.isna(post_value)) or bool(pd.isna(count_value)):
            continue
        post_id = str(post_value).strip()
        try:
            count = int(cast(Any, count_value))
        except (TypeError, ValueError):
            continue
        existing = counts.get(post_id)
        if existing is not None and existing != count:
            raise ValueError(
                "metadata 存在冲突 downloaded_count: "
                f"post_id={post_id!r}, values={existing}/{count}"
            )
        counts[post_id] = count
    return counts


def build_url(base_url_template: str, post_id: str, image_index: int) -> str:
    """构建图片 URL。"""
    return base_url_template.format(post_id=post_id, image_index=image_index)


def _route_post_sort_key(post_id: str) -> int:
    """把规范 PornPics post_id 转成数值排序键。"""
    if not post_id.isdigit():
        raise ValueError(f"路由清单 post_id 必须是纯数字: {post_id!r}")
    return int(post_id)


def iter_post_image_routes(
    parquet_path: str,
    post_filter: Optional[Set[str]] = None,
    batch_size: int = 65536,
) -> Iterator[PostImageRoutes]:
    """流式读取已按 `(post_id,image_index)` 排序的逐图路由清单。

    Args:
        parquet_path: `prepare_post_crop_routes.py` 生成的路由 Parquet
        post_filter: 可选的 post 白名单
        batch_size: PyArrow 单批行数

    Yields:
        每个 post 的完整 canonical 图片路由
    """
    try:
        import pyarrow.parquet as pq
    except Exception as exc:
        raise RuntimeError(f"读取路由 parquet 需要 pyarrow: {exc}") from exc

    required_columns = [
        "post_id",
        "image_index",
        "image_name",
        "source_url",
        "source_location",
        "source_status",
        "source_is_valid",
        "source_http_status",
    ]
    parquet_file = pq.ParquetFile(parquet_path)
    missing_columns = [
        column for column in required_columns if column not in parquet_file.schema.names
    ]
    if missing_columns:
        raise ValueError("路由 parquet 缺少列: " + ", ".join(missing_columns))

    current_post_id: Optional[str] = None
    current_post_key: Optional[int] = None
    current_images: List[ImageRoute] = []
    previous_image_index: Optional[int] = None

    for batch in parquet_file.iter_batches(
        batch_size=max(1, int(batch_size)), columns=required_columns
    ):
        for row in batch.to_pylist():
            raw_post_id = row.get("post_id")
            raw_image_index = row.get("image_index")
            if raw_post_id is None or raw_image_index is None:
                raise ValueError("路由清单存在空 post_id 或 image_index")
            post_id = str(raw_post_id).strip()
            image_index = int(raw_image_index)
            if image_index < 0:
                raise ValueError(
                    f"路由清单 image_index 不能为负数: {post_id}/{image_index}"
                )
            post_key = _route_post_sort_key(post_id)

            if current_post_id is None:
                current_post_id = post_id
                current_post_key = post_key
            elif post_id != current_post_id:
                assert current_post_key is not None
                if post_key <= current_post_key:
                    raise ValueError(
                        "路由清单未按数值 post_id 排序: "
                        f"{current_post_id!r} -> {post_id!r}"
                    )
                if post_filter is None or current_post_id in post_filter:
                    yield PostImageRoutes(
                        post_id=current_post_id, images=tuple(current_images)
                    )
                current_post_id = post_id
                current_post_key = post_key
                current_images = []
                previous_image_index = None

            if previous_image_index is not None:
                if image_index == previous_image_index:
                    raise ValueError(
                        "路由清单存在重复 (post_id,image_index): "
                        f"{post_id}/{image_index}"
                    )
                if image_index < previous_image_index:
                    raise ValueError(
                        "路由清单未按 image_index 排序: "
                        f"{post_id}/{previous_image_index} -> {image_index}"
                    )
            source_url_value = row.get("source_url")
            source_http_status_value = row.get("source_http_status")
            image_name_value = row.get("image_name")
            route = ImageRoute(
                post_id=post_id,
                image_index=image_index,
                image_name=(
                    str(image_name_value).strip()
                    if image_name_value is not None
                    and str(image_name_value).strip()
                    else f"{image_index}.webp"
                ),
                source_url=(
                    str(source_url_value).strip()
                    if source_url_value is not None
                    and str(source_url_value).strip()
                    else None
                ),
                source_location=(
                    str(row["source_location"]).strip()
                    if row.get("source_location") is not None
                    else None
                ),
                source_status=str(row.get("source_status") or "").strip(),
                source_is_valid=row.get("source_is_valid") is True,
                source_http_status=(
                    int(source_http_status_value)
                    if source_http_status_value is not None
                    else None
                ),
            )
            if route.source_url is not None and not route.is_available:
                raise ValueError(
                    "路由清单包含未经确认 HTTP 200 的实际 URL: "
                    f"{post_id}/{image_index} {route.source_url}"
                )
            current_images.append(route)
            previous_image_index = image_index

    if current_post_id is not None and (
        post_filter is None or current_post_id in post_filter
    ):
        yield PostImageRoutes(post_id=current_post_id, images=tuple(current_images))


def find_missing_route_posts(
    parquet_path: str, expected_post_ids: Set[str], batch_size: int = 65536
) -> Set[str]:
    """完整扫描并校验路由清单，返回没有覆盖的候选 post。"""
    remaining = set(expected_post_ids)
    if not remaining:
        return remaining
    for post_routes in iter_post_image_routes(
        parquet_path, post_filter=remaining, batch_size=batch_size
    ):
        remaining.discard(post_routes.post_id)
    return remaining


def backoff_sleep(base: float, attempt: int, jitter: float = 0.2) -> None:
    """指数退避等待。"""
    delay = max(0.0, base) * (2**attempt) + random.uniform(0.0, max(0.0, jitter))
    if delay > 0.0:
        time.sleep(delay)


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
        self.session.headers.update({"User-Agent": "wm-post-crop/2.0"})

    def close(self) -> None:
        """关闭会话。"""
        self.session.close()

    def download(self, url: str) -> Tuple[Optional[bytes], Optional[str]]:
        """下载图片，失败时按指数退避重试。"""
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
                        "下载重试: url=%s, attempt=%d/%d, error=%s",
                        url,
                        attempt + 1,
                        max_attempts,
                        last_error,
                    )
                    backoff_sleep(self.retry_base, attempt)
        return None, last_error


def now_iso() -> str:
    """返回 ISO 时间戳（UTC）。"""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def build_destination_id(endpoint: str, bucket: str) -> str:
    """基于非敏感 R2 目标信息生成稳定身份。"""
    normalized_endpoint = endpoint.strip().rstrip("/")
    normalized_bucket = bucket.strip()
    if not normalized_endpoint or not normalized_bucket:
        raise ValueError("R2 endpoint 和 bucket 不能为空")
    raw = f"{normalized_endpoint}\n{normalized_bucket}".encode("utf-8")
    return "r2:" + hashlib.sha256(raw).hexdigest()


def build_run_fingerprint(
    run_id: str,
    csv_path: str,
    metadata_parquet: Optional[str],
    base_url_template: Optional[str],
    policy_preset: str,
    image_routes_parquet: Optional[str] = None,
    completed_manifest_parquet: Optional[str] = None,
    completed_manifest_sha256: Optional[str] = None,
    completed_manifest_rows: Optional[int] = None,
) -> str:
    """绑定批次输入与输出策略，防止同目标跨批次误用成功状态。"""

    def file_identity(file_path: str) -> Dict[str, Any]:
        path = Path(file_path).resolve()
        stat = path.stat()
        return {
            "path": str(path),
            "size": stat.st_size,
            "mtime_ns": stat.st_mtime_ns,
        }

    normalized_run_id = run_id.strip()
    if not normalized_run_id:
        raise ValueError("run_id 不能为空")

    cfg = CropConfig()
    if image_routes_parquet:
        source_identity: Dict[str, Any] = {
            "mode": "explicit_image_routes",
            "image_routes_parquet": file_identity(image_routes_parquet),
        }
    else:
        if not metadata_parquet or not base_url_template:
            raise ValueError("legacy 模式必须同时提供 metadata parquet 和 URL 模板")
        source_identity = {
            "mode": "legacy_url_template",
            "metadata_parquet": file_identity(metadata_parquet),
            "base_url_template": base_url_template,
        }

    payload = {
        "version": RUN_FINGERPRINT_VERSION,
        "run_id": normalized_run_id,
        "detection_csv": file_identity(csv_path),
        "source": source_identity,
        "policy_preset": policy_preset,
        "crop_caps": {
            "top": cfg.max_cut_top_ratio,
            "bottom": cfg.max_cut_bottom_ratio,
            "left": cfg.max_cut_left_ratio,
            "right": cfg.max_cut_right_ratio,
        },
        "output": {
            "format": "WEBP",
            "quality": OUTPUT_WEBP_QUALITY,
            "method": OUTPUT_WEBP_METHOD,
            "key_schema": "{prefix}/{post_id}/{image_index}.webp",
        },
    }
    if completed_manifest_parquet:
        normalized_completed_sha256 = str(
            completed_manifest_sha256 or ""
        ).strip().lower()
        if re.fullmatch(r"[0-9a-f]{64}", normalized_completed_sha256) is None:
            raise ValueError("旧完成清单 SHA-256 确认值无效")
        if completed_manifest_rows is None or int(completed_manifest_rows) <= 0:
            raise ValueError("旧完成清单行数确认值无效")
        payload["completed_outputs"] = {
            "manifest": file_identity(completed_manifest_parquet),
            "expected_sha256": normalized_completed_sha256,
            "expected_rows": int(completed_manifest_rows),
        }
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def validate_r2_prefix(prefix: str) -> str:
    """校验 R2 前缀，避免静默归一化导致写入意外路径。"""
    if not isinstance(prefix, str) or not prefix:
        raise ValueError("R2 prefix 不能为空")
    if prefix != prefix.strip():
        raise ValueError("R2 prefix 不能包含首尾空白")
    if prefix.startswith("/") or prefix.endswith("/"):
        raise ValueError("R2 prefix 不能以 / 开头或结尾")
    if "\\" in prefix:
        raise ValueError("R2 prefix 不能包含反斜杠")

    segments = prefix.split("/")
    if any(
        not segment
        or segment in {".", ".."}
        or R2_KEY_SEGMENT_RE.fullmatch(segment) is None
        for segment in segments
    ):
        raise ValueError(
            "R2 prefix 只能由安全路径段组成，段内允许字母、数字、点、下划线、等号和连字符"
        )
    return prefix


def build_r2_key(prefix: str, post_id: str, image_index: int) -> str:
    """按固定合约生成 `{prefix}/{post_id}/{image_index}.webp`。"""
    safe_prefix = validate_r2_prefix(prefix)
    if (
        not isinstance(post_id, str)
        or post_id in {"", ".", ".."}
        or post_id != post_id.strip()
        or R2_KEY_SEGMENT_RE.fullmatch(post_id) is None
    ):
        raise ValueError(f"post_id 不能安全用于 R2 key: {post_id!r}")
    if isinstance(image_index, bool) or not isinstance(image_index, int) or image_index < 0:
        raise ValueError(f"image_index 必须是非负整数: {image_index!r}")
    return f"{safe_prefix}/{post_id}/{image_index}.webp"


def make_completed_output_token(upload_key: str) -> bytes:
    """把已完成目标 key 压缩为适合数百万条内存查找的固定长度 token。"""
    return hashlib.blake2b(upload_key.encode("utf-8"), digest_size=16).digest()


def load_completed_output_tokens(
    parquet_path: str,
    *,
    expected_prefix: str,
    expected_sha256: str,
    expected_rows: int,
    batch_size: int = 65536,
) -> Set[bytes]:
    """验证并加载权威旧完成清单，返回不可覆盖的目标 key token。"""
    normalized_sha256 = str(expected_sha256).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", normalized_sha256):
        raise ValueError("旧完成清单预期 SHA-256 必须是 64 位十六进制")
    if int(expected_rows) <= 0:
        raise ValueError("旧完成清单预期行数必须大于 0")

    path = Path(parquet_path)
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    actual_sha256 = digest.hexdigest()
    if actual_sha256 != normalized_sha256:
        raise ValueError(
            "旧完成清单 SHA-256 不匹配: "
            f"expected={normalized_sha256}, actual={actual_sha256}"
        )

    try:
        import pyarrow.parquet as pq
    except Exception as exc:
        raise RuntimeError(f"读取旧完成清单 parquet 需要 pyarrow: {exc}") from exc

    required_columns = ["post_id", "image_index", "new_r2_key"]
    parquet_file = pq.ParquetFile(path)
    missing_columns = [
        column for column in required_columns if column not in parquet_file.schema.names
    ]
    if missing_columns:
        raise ValueError("旧完成清单缺少列: " + ", ".join(missing_columns))

    completed_tokens: Set[bytes] = set()
    row_count = 0
    for batch in parquet_file.iter_batches(
        batch_size=max(1, int(batch_size)), columns=required_columns
    ):
        for row in batch.to_pylist():
            raw_post_id = row.get("post_id")
            raw_image_index = row.get("image_index")
            raw_key = row.get("new_r2_key")
            if raw_post_id is None or raw_image_index is None or raw_key is None:
                raise ValueError("旧完成清单存在空 post_id、image_index 或 new_r2_key")
            post_id = str(raw_post_id).strip()
            image_index = int(raw_image_index)
            if image_index < 0:
                raise ValueError(
                    f"旧完成清单 image_index 不能为负数: {post_id}/{image_index}"
                )
            expected_key = build_r2_key(expected_prefix, post_id, image_index)
            actual_key = str(raw_key).strip()
            if actual_key != expected_key:
                raise ValueError(
                    "旧完成清单 new_r2_key 与固定 key schema 不匹配: "
                    f"identity={post_id}/{image_index}, "
                    f"expected={expected_key!r}, actual={actual_key!r}"
                )
            token = make_completed_output_token(actual_key)
            if token in completed_tokens:
                raise ValueError(
                    "旧完成清单存在重复 (post_id,image_index): "
                    f"{post_id}/{image_index}"
                )
            completed_tokens.add(token)
            row_count += 1

    if row_count != int(expected_rows):
        raise ValueError(
            "旧完成清单行数不匹配: "
            f"expected={int(expected_rows)}, actual={row_count}"
        )
    return completed_tokens


def validate_destination_confirmation(
    actual_bucket: str,
    actual_prefix: str,
    expected_bucket: str,
    expected_prefix: str,
) -> None:
    """要求运行目标与操作者独立声明的期望目标完全一致。"""
    actual_bucket = actual_bucket.strip()
    expected_bucket = expected_bucket.strip()
    if not expected_bucket:
        raise ValueError("expected R2 bucket 不能为空")
    if actual_bucket != expected_bucket:
        raise ValueError(
            f"R2 bucket 与 expected bucket 不一致: actual={actual_bucket!r}, expected={expected_bucket!r}"
        )

    safe_actual_prefix = validate_r2_prefix(actual_prefix)
    safe_expected_prefix = validate_r2_prefix(expected_prefix)
    if safe_actual_prefix != safe_expected_prefix:
        raise ValueError(
            "R2 prefix 与 expected prefix 不一致: "
            f"actual={safe_actual_prefix!r}, expected={safe_expected_prefix!r}"
        )


def validate_endpoint_confirmation(
    actual_endpoint: str, expected_endpoint: str
) -> None:
    """确认实际 endpoint，防止同名 bucket 被写到错误 R2 account。"""
    normalized_actual = actual_endpoint.strip().rstrip("/")
    normalized_expected = expected_endpoint.strip().rstrip("/")
    if not normalized_expected:
        raise ValueError("expected R2 endpoint 不能为空")
    if normalized_actual != normalized_expected:
        raise ValueError(
            "R2 endpoint 与 expected endpoint 不一致: "
            f"actual={normalized_actual!r}, expected={normalized_expected!r}"
        )


def make_state_token(
    destination_id: str, run_fingerprint: str, upload_key: str
) -> bytes:
    """构建绑定目标、批次和 key 的紧凑状态摘要。"""
    raw = f"{destination_id}\n{run_fingerprint}\n{upload_key}".encode("utf-8")
    return hashlib.blake2b(raw, digest_size=16).digest()


def load_uploaded_state(
    state_file: str,
    destination_id: str,
    run_fingerprint: str,
    adopt_legacy: bool = False,
    expected_prefix: Optional[str] = None,
) -> Set[bytes]:
    """加载当前目标状态；旧状态只有显式采用且 key 完全匹配时才生效。"""
    state_path = Path(state_file)
    uploaded: Set[bytes] = set()
    if not state_path.exists():
        return uploaded

    legacy_count = 0
    adopted_legacy_count = 0
    with open(state_path, "r", encoding="utf-8") as fp:
        for line in fp:
            text = line.strip()
            if not text:
                continue
            try:
                record = json.loads(text)
            except json.JSONDecodeError:
                continue

            record_destination = str(record.get("destination_id", "")).strip()
            record_run_fingerprint = str(
                record.get("run_fingerprint", "")
            ).strip()
            upload_key = str(record.get("upload_key", "")).strip()
            if not record_destination or not record_run_fingerprint:
                legacy_count += 1
                can_adopt_scope = (
                    not record_destination or record_destination == destination_id
                ) and (
                    not record_run_fingerprint
                    or record_run_fingerprint == run_fingerprint
                )
                if adopt_legacy and expected_prefix and can_adopt_scope:
                    post_id = str(record.get("post_id", "")).strip()
                    try:
                        image_index = int(record.get("image_index"))
                        expected_key = build_r2_key(
                            expected_prefix, post_id, image_index
                        )
                    except (TypeError, ValueError):
                        continue
                    if upload_key == expected_key:
                        uploaded.add(
                            make_state_token(
                                destination_id, run_fingerprint, upload_key
                            )
                        )
                        adopted_legacy_count += 1
                continue
            if (
                record_destination != destination_id
                or record_run_fingerprint != run_fingerprint
                or not upload_key
            ):
                continue
            uploaded.add(
                make_state_token(
                    record_destination, record_run_fingerprint, upload_key
                )
            )
    if adopted_legacy_count:
        logging.warning(
            "已显式采用 %d/%d 条旧版状态并绑定到当前确认目标",
            adopted_legacy_count,
            legacy_count,
        )
    elif legacy_count:
        logging.warning(
            "状态文件中有 %d 条旧版记录缺少 R2 目标或批次身份，已安全忽略",
            legacy_count,
        )
    return uploaded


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
        self.r2_prefix = validate_r2_prefix(r2_prefix)
        self.max_pool_connections = max_pool_connections
        self.retry_base = retry_base
        self.endpoint = ""
        self.bucket = ""
        self.destination_id = ""
        self._uploader: Optional[Dict[str, Any]] = None
        self._init_uploader()

    def _init_uploader(self) -> None:
        account_id = get_env_str("R2_ACCOUNT_ID")
        access_key = get_env_str("R2_ACCESS_KEY_ID")
        secret_key = get_env_str("R2_SECRET_ACCESS_KEY")
        bucket = get_env_str("R2_BUCKET")
        default_endpoint = (
            f"https://{account_id}.r2.cloudflarestorage.com" if account_id else None
        )
        endpoint = get_env_str("R2_ENDPOINT", default_endpoint)

        if not self.dry_run and (
            not account_id or not access_key or not secret_key or not bucket
        ):
            raise RuntimeError(
                "缺少 R2 环境变量: R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/R2_SECRET_ACCESS_KEY/R2_BUCKET"
            )

        self.endpoint = (endpoint or "").strip().rstrip("/")
        self.bucket = (bucket or "").strip()
        if self.endpoint and self.bucket:
            self.destination_id = build_destination_id(self.endpoint, self.bucket)

        if self.dry_run:
            return

        try:
            import boto3
            from botocore.client import Config
        except Exception as exc:
            raise RuntimeError(f"无法初始化 R2 上传器，请安装 boto3/botocore: {exc}")

        client = boto3.client(
            "s3",
            endpoint_url=self.endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="auto",
            config=Config(
                signature_version="s3v4",
                retries={"max_attempts": 3, "mode": "standard"},
                max_pool_connections=max(1, self.max_pool_connections),
            ),
        )
        self._uploader = {"client": client, "bucket": self.bucket}

    def make_key(self, post_id: str, image_index: int) -> str:
        """生成 R2 对象键。"""
        return build_r2_key(self.r2_prefix, post_id, image_index)

    def upload(
        self,
        post_id: str,
        image_index: int,
        payload: bytes,
        retries: int,
        content_type: str = "image/webp",
    ) -> Tuple[bool, str, Optional[str]]:
        """上传图片到 R2，返回 (是否成功, 对象键, 错误信息)。"""
        key = self.make_key(post_id, image_index)
        if self.dry_run:
            return True, key, None

        if isinstance(self._uploader, dict):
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
                            "上传重试: key=%s, attempt=%d/%d, error=%s",
                            key,
                            attempt + 1,
                            max_attempts,
                            last_error,
                        )
                        backoff_sleep(self.retry_base, attempt)
            logging.error("上传失败: %s, 错误: %s", key, last_error)
            return False, key, last_error

        return False, key, "上传器未初始化"


def read_oriented_image_size(image_bytes: bytes) -> Tuple[int, int]:
    """读取应用 EXIF 方向后的图片尺寸，保持规划与实际编码一致。"""
    with Image.open(io.BytesIO(image_bytes)) as image:
        oriented = ImageOps.exif_transpose(image)
        return oriented.size


def missing_required_sample_indices(
    required_indices: Iterable[int], image_bytes_map: Dict[int, bytes]
) -> List[int]:
    """返回下载且解码后仍不可用的必需策略样本序号。"""
    available = set(image_bytes_map)
    return sorted(set(required_indices) - available)


def build_sample_detections(
    post_id: str,
    detection_rows: Dict[int, DetectionRow],
    image_bytes_map: Dict[int, bytes],
) -> List[SampleDetection]:
    """构建用于策略推断的样本检测。"""
    samples: List[SampleDetection] = []
    for sample_idx in (0, 1):
        row = detection_rows.get(sample_idx)
        if row is None or not row.has_watermark or not row.bboxes:
            continue
        image_bytes = image_bytes_map.get(sample_idx)
        if image_bytes is None:
            continue
        try:
            width, height = read_oriented_image_size(image_bytes)
        except Exception as exc:
            logging.warning(
                "post=%s 样本图解码失败: image_index=%d, error=%s",
                post_id,
                sample_idx,
                exc,
            )
            continue
        samples.append(
            SampleDetection(
                image_id=f"{post_id}_{sample_idx}",
                width=width,
                height=height,
                bboxes=row.bboxes,
            )
        )
    return samples


def crop_encode_worker(task: Dict[str, Any]) -> Dict[str, Any]:
    """进程池 worker：按计划裁切并编码输出。"""
    image_bytes = task["image_bytes"]
    rect_norm = task.get("crop_rect_norm")
    should_apply = bool(task.get("plan_applied", False))
    webp_quality = int(task.get("webp_quality", 90))
    webp_method = int(task.get("webp_method", OUTPUT_WEBP_METHOD))

    try:
        with Image.open(io.BytesIO(image_bytes)) as source_image:
            applied = bool(should_apply and rect_norm)
            exif_orientation = source_image.getexif().get(274, 1)
            if (
                not applied
                and source_image.format == "WEBP"
                and exif_orientation in (None, 1)
            ):
                return {
                    "ok": True,
                    "payload": image_bytes,
                    "applied": False,
                    "error": None,
                }

            oriented_image = ImageOps.exif_transpose(source_image)
            output_image: Image.Image = oriented_image
            if should_apply and rect_norm:
                width, height = oriented_image.size
                top, left, bottom, right = rect_norm
                x0 = max(0, min(width - 1, int(round(float(left) * width))))
                y0 = max(0, min(height - 1, int(round(float(top) * height))))
                x1 = max(x0 + 1, min(width, int(round(float(right) * width))))
                y1 = max(y0 + 1, min(height, int(round(float(bottom) * height))))
                output_image = oriented_image.crop((x0, y0, x1, y1))
            if output_image.mode != "RGB":
                output_image = output_image.convert("RGB")
            out_buffer = io.BytesIO()
            output_image.save(
                out_buffer, format="WEBP", quality=webp_quality, method=webp_method
            )
            return {
                "ok": True,
                "payload": out_buffer.getvalue(),
                "applied": applied,
                "error": None,
            }
    except Exception as exc:
        return {"ok": False, "payload": None, "applied": False, "error": str(exc)}


def allocate_per_post_inflight(global_limit: int, post_workers: int) -> int:
    """把阶段全局在途上限均摊为每个 post 的局部窗口。"""
    safe_global_limit = max(1, int(global_limit))
    safe_post_workers = max(1, int(post_workers))
    return max(1, safe_global_limit // safe_post_workers)


def cap_post_workers_for_global_limits(
    requested_post_workers: int, *global_limits: int
) -> int:
    """用最小阶段全局上限约束 post 并发，确保局部窗口总和不超限。"""
    safe_requested = max(1, int(requested_post_workers))
    safe_limits = [max(1, int(limit)) for limit in global_limits]
    return min([safe_requested, *safe_limits])


def make_process_executor(max_workers: int) -> ProcessPoolExecutor:
    """使用 spawn 创建裁切进程，避免多线程进程内 fork 死锁。"""
    return ProcessPoolExecutor(
        max_workers=max(1, int(max_workers)),
        mp_context=multiprocessing.get_context("spawn"),
    )


def iter_bounded_futures(
    executor: ThreadPoolExecutor,
    function: Callable[[Any], Any],
    items: Iterable[Any],
    max_inflight: int,
) -> Iterator[Future]:
    """按固定窗口提交任务，避免为全量 item 一次性创建 Future。"""
    safe_max_inflight = max(1, int(max_inflight))
    item_iter = iter(items)
    pending: Set[Future] = set()
    exhausted = False

    while pending or not exhausted:
        while not exhausted and len(pending) < safe_max_inflight:
            try:
                item = next(item_iter)
            except StopIteration:
                exhausted = True
                break
            pending.add(executor.submit(function, item))

        if not pending:
            break

        done, not_done = wait(list(pending), return_when=FIRST_COMPLETED)
        pending = set(not_done)
        for future in done:
            yield future


def cancel_and_drain_future_maps(
    *future_maps: Dict[Future, Any],
) -> None:
    """取消未开始任务并等待已开始任务结束，防止共享执行器遗留 orphan Future。"""
    futures: Set[Future] = set()
    for future_map in future_maps:
        futures.update(future_map)
    for future in futures:
        future.cancel()
    if futures:
        wait(list(futures))
    for future_map in future_maps:
        future_map.clear()


def process_posts(args: argparse.Namespace) -> int:
    """执行主处理流程，返回 0=成功、1=预检失败、2=存在图片失败。"""
    level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")

    loaded_env_path = str(getattr(args, "_loaded_env_path", "")).strip()
    if loaded_env_path:
        logging.info("已加载环境配置: %s", loaded_env_path)

    logging.info(
        "启动: dry_run=%s force=%s max_posts=%d",
        args.dry_run,
        args.force,
        int(args.max_posts),
    )
    image_routes_parquet = (
        str(getattr(args, "image_routes_parquet", "") or "").strip() or None
    )
    completed_manifest_parquet = (
        str(getattr(args, "completed_manifest_parquet", "") or "").strip() or None
    )
    expected_completed_manifest_sha256 = (
        str(getattr(args, "expected_completed_manifest_sha256", "") or "").strip()
        or None
    )
    expected_completed_manifest_rows = int(
        getattr(args, "expected_completed_manifest_rows", 0) or 0
    )
    metadata_parquet = (
        str(getattr(args, "metadata_parquet", "") or "").strip() or None
    )
    base_url_template = (
        str(getattr(args, "base_url_template", "") or "").strip() or None
    )
    logging.debug(
        "配置细节: post_filters=%d csv=%s routes=%s completed=%s metadata=%s "
        "url_template=%s retries(d/u)=%d/%d",
        len(args.post_id),
        args.csv_path,
        image_routes_parquet,
        completed_manifest_parquet,
        metadata_parquet,
        base_url_template,
        int(args.download_retries),
        int(args.upload_retries),
    )

    requested_posts: Optional[Set[str]] = set(args.post_id) if args.post_id else None
    logging.info("加载检测 CSV: %s", args.csv_path)
    try:
        detections = load_detection_samples(args.csv_path, requested_posts)
    except Exception as exc:
        logging.error("读取检测 CSV 失败: %s", exc)
        return 1
    detection_row_count = sum(len(rows) for rows in detections.values())
    logging.info(
        "检测加载完成: post=%d 样本行=%d",
        len(detections),
        detection_row_count,
    )
    if not detections:
        logging.warning("未读取到有效检测行，退出")
        return 1

    candidate_posts = sorted(detections.keys())
    if args.max_posts > 0:
        candidate_posts = candidate_posts[: args.max_posts]
    if not candidate_posts:
        logging.warning("没有可处理的 post")
        return 1

    legacy_download_counts: Optional[Dict[str, int]] = None
    if image_routes_parquet:
        logging.info("预检逐图 R2 路由覆盖: %s", image_routes_parquet)
        try:
            missing_route_posts = find_missing_route_posts(
                image_routes_parquet, set(candidate_posts)
            )
        except Exception as exc:
            logging.error("读取逐图 R2 路由失败: %s", exc)
            return 1
        if missing_route_posts:
            examples = sorted(missing_route_posts)[:20]
            logging.error(
                "逐图 R2 路由未覆盖 %d 个检测 post，未启动任何下载或上传；示例=%s",
                len(missing_route_posts),
                examples,
            )
            return 1
        logging.info(
            "逐图 R2 路由覆盖预检通过: candidate_post=%d", len(candidate_posts)
        )
    else:
        if not metadata_parquet or not base_url_template:
            logging.error(
                "未提供逐图 R2 路由，legacy 模式缺少 metadata 或 URL 模板"
            )
            return 1
        logging.info("加载 metadata parquet: %s", metadata_parquet)
        try:
            legacy_download_counts = load_download_counts(metadata_parquet)
        except Exception as exc:
            logging.error("读取 metadata parquet 失败: %s", exc)
            return 1
        logging.info("metadata 加载完成: post=%d", len(legacy_download_counts))

    completed_output_tokens: Set[bytes] = set()
    if completed_manifest_parquet:
        logging.info(
            "加载不可覆盖的旧完成清单: path=%s expected_rows=%d",
            completed_manifest_parquet,
            expected_completed_manifest_rows,
        )
        try:
            completed_output_tokens = load_completed_output_tokens(
                completed_manifest_parquet,
                expected_prefix=args.r2_prefix,
                expected_sha256=expected_completed_manifest_sha256 or "",
                expected_rows=expected_completed_manifest_rows,
            )
        except Exception as exc:
            logging.error("读取旧完成清单失败，未启动任何下载或上传: %s", exc)
            return 1
        logging.info(
            "旧完成清单验证通过: protected_keys=%d sha256=%s",
            len(completed_output_tokens),
            expected_completed_manifest_sha256,
        )

    run_id = str(args.run_id or "dry-run").strip()
    try:
        run_fingerprint = build_run_fingerprint(
            run_id,
            args.csv_path,
            metadata_parquet,
            base_url_template,
            args.policy_preset,
            image_routes_parquet=image_routes_parquet,
            completed_manifest_parquet=completed_manifest_parquet,
            completed_manifest_sha256=expected_completed_manifest_sha256,
            completed_manifest_rows=expected_completed_manifest_rows,
        )
    except (OSError, ValueError) as exc:
        logging.error("构建批次指纹失败: %s", exc)
        return 1
    logging.info(
        "批次身份: run_id=%s fingerprint=%s",
        run_id,
        run_fingerprint,
    )

    success_logger = JsonlAppendLogger(args.success_log, flush_every=100)
    failed_logger = JsonlAppendLogger(args.failed_log)
    crop_logger = JsonlAppendLogger(args.crop_log, flush_every=100)
    state_logger = JsonlAppendLogger(args.state_file, flush_every=100)

    uploader = R2UploadClient(
        dry_run=args.dry_run,
        r2_prefix=args.r2_prefix,
        max_pool_connections=max(1, int(args.r2_max_pool_connections)),
        retry_base=float(args.upload_retry_base),
    )
    logging.info(
        "R2 目标: endpoint=%s bucket=%s prefix=%s destination_id=%s",
        uploader.endpoint or "(dry-run 未配置)",
        uploader.bucket or "(dry-run 未配置)",
        uploader.r2_prefix,
        uploader.destination_id or "(dry-run 未配置)",
    )
    try:
        for post_id in candidate_posts:
            uploader.make_key(post_id, 0)
    except ValueError as exc:
        logging.error("R2 key 预检失败，未启动任何下载或上传: %s", exc)
        return 1

    uploaded_state: Set[bytes] = set()
    if args.force:
        logging.info(
            "已启用 --force：忽略本轮历史状态，但仍保留旧完成清单中的对象"
        )
    elif args.dry_run or not uploader.destination_id:
        logging.info("dry-run 或目标未完整配置：不复用历史上传状态")
    else:
        uploaded_state = load_uploaded_state(
            args.state_file,
            uploader.destination_id,
            run_fingerprint,
            adopt_legacy=bool(args.adopt_legacy_state),
            expected_prefix=uploader.r2_prefix,
        )
        logging.info("已加载历史成功状态: %d 条", len(uploaded_state))

    download_workers = max(1, int(args.download_workers))
    process_workers = max(1, int(args.process_workers))
    upload_workers = max(1, int(args.upload_workers))
    requested_post_workers = max(1, int(args.post_workers))
    post_max_inflight = max(1, int(args.post_max_inflight))
    global_download_max_inflight = max(1, int(args.download_max_inflight))
    global_process_max_inflight = max(1, int(args.process_max_inflight))
    global_upload_max_inflight = max(1, int(args.upload_max_inflight))
    post_workers = cap_post_workers_for_global_limits(
        requested_post_workers,
        global_download_max_inflight,
        global_process_max_inflight,
        global_upload_max_inflight,
    )
    download_max_inflight = allocate_per_post_inflight(
        global_download_max_inflight, post_workers
    )
    process_max_inflight = allocate_per_post_inflight(
        global_process_max_inflight, post_workers
    )
    upload_max_inflight = allocate_per_post_inflight(
        global_upload_max_inflight, post_workers
    )

    logging.info(
        "并发: post_workers=%d(requested=%d) post_inflight=%d download=%d process=%d upload=%d",
        post_workers,
        requested_post_workers,
        post_max_inflight,
        download_workers,
        process_workers,
        upload_workers,
    )
    logging.debug(
        "并发细节: download_inflight=%d global=%d process_inflight=%d global=%d upload_inflight=%d global=%d",
        download_max_inflight,
        global_download_max_inflight,
        process_max_inflight,
        global_process_max_inflight,
        upload_max_inflight,
        global_upload_max_inflight,
    )

    download_client = DownloadClient(
        pool_connections=max(1, int(args.http_pool_connections)),
        connect_timeout=float(args.download_connect_timeout),
        read_timeout=float(args.download_read_timeout),
        retries=int(args.download_retries),
        retry_base=float(args.download_retry_base),
        adapter_retries=int(args.http_adapter_retries),
    )

    download_executor: Optional[ThreadPoolExecutor] = None
    upload_executor: Optional[ThreadPoolExecutor] = None
    process_executor: Optional[ProcessPoolExecutor] = None
    post_executor: Optional[ThreadPoolExecutor] = None

    keep_box = KeepBoxNorm(ymin=0.0, xmin=0.0, ymax=1.0, xmax=1.0)
    cfg = CropConfig()
    logging.info(
        "裁切策略: preset=%s caps(top/bottom/left/right)=%.0f%%/%.0f%%/%.0f%%/%.0f%%",
        args.policy_preset,
        cfg.max_cut_top_ratio * 100.0,
        cfg.max_cut_bottom_ratio * 100.0,
        cfg.max_cut_left_ratio * 100.0,
        cfg.max_cut_right_ratio * 100.0,
    )
    state_lock = threading.Lock()
    stats = ThreadSafeStats()
    shutdown_event = threading.Event()

    def iter_legacy_post_routes() -> Iterator[PostImageRoutes]:
        """把旧 metadata + URL 模板转换为统一的显式路由对象。"""
        assert legacy_download_counts is not None
        assert base_url_template is not None
        for legacy_post_id in candidate_posts:
            image_count = legacy_download_counts.get(legacy_post_id)
            if image_count is None or image_count <= 0:
                yield PostImageRoutes(post_id=legacy_post_id, images=())
                continue
            yield PostImageRoutes(
                post_id=legacy_post_id,
                images=tuple(
                    ImageRoute(
                        post_id=legacy_post_id,
                        image_index=image_index,
                        image_name=f"{image_index}.webp",
                        source_url=build_url(
                            base_url_template, legacy_post_id, image_index
                        ),
                        source_location="legacy_url_template",
                        source_status="http_200",
                        source_is_valid=True,
                        source_http_status=200,
                    )
                    for image_index in range(image_count)
                ),
            )

    if image_routes_parquet:
        candidate_route_items: Iterable[PostImageRoutes] = iter_post_image_routes(
            image_routes_parquet, set(candidate_posts)
        )
    else:
        candidate_route_items = iter_legacy_post_routes()

    logging.info("计划处理 post 数量: %d", len(candidate_posts))

    def process_single_post(post_routes: PostImageRoutes) -> None:
        """处理单个 post（在共享执行器上并发执行）。"""
        post_id = post_routes.post_id
        assert download_executor is not None
        assert upload_executor is not None
        download_executor_local = download_executor
        upload_executor_local = upload_executor

        local_uploaded = 0
        local_failed = 0
        local_skipped = 0
        pending_indices: List[int] = []
        pending_downloads: Dict[Future, int] = {}
        proc_futures: Dict[Future, Dict[str, Any]] = {}
        upload_futures: Dict[Future, Dict[str, Any]] = {}
        stats.add(posts=1)

        try:
            if shutdown_event.is_set():
                logging.debug("post=%s 检测到清理信号，跳过", post_id)
                return

            image_count = len(post_routes.images)
            if image_count <= 0:
                error_text = (
                    "逐图路由没有图片"
                    if image_routes_parquet
                    else "metadata 缺失 downloaded_count 或 downloaded_count<=0"
                )
                logging.warning("跳过 post=%s: %s", post_id, error_text)
                failed_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "stage": "image_routes" if image_routes_parquet else "metadata",
                        "error": error_text,
                    }
                )
                local_failed += 1
                return
            if not post_routes.is_complete:
                missing_indices = list(post_routes.missing_indices)
                error_text = (
                    "逐图路由存在无 HTTP 200 实际 URL 的图片，post 本轮零上传: "
                    f"missing_indices={missing_indices}"
                )
                logging.error("post=%s %s", post_id, error_text)
                failed_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "stage": "image_routes",
                        "error": error_text,
                    }
                )
                crop_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "applied": False,
                        "steps": [],
                        "crop_rect_norm": None,
                        "reason": error_text,
                        "score": 0.0,
                        "confidence": "low",
                        "upload_key": None,
                    }
                )
                local_failed = max(local_failed, image_count)
                return
            route_by_index = {
                image.image_index: image for image in post_routes.images
            }

            sample_rows = detections.get(post_id, {})
            invalid_sample_rows = [
                row for row in sample_rows.values() if not row.valid
            ]
            if invalid_sample_rows:
                invalid_indices = sorted(row.image_index for row in invalid_sample_rows)
                invalid_reasons = {
                    str(row.image_index): row.error or "未知检测解析错误"
                    for row in invalid_sample_rows
                }
                error_text = (
                    "检测样本无效，post 本轮零上传: "
                    f"invalid_indices={invalid_indices}, reasons={invalid_reasons}"
                )
                logging.error("post=%s %s", post_id, error_text)
                local_failed = max(local_failed, image_count)
                failed_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "stage": "detection",
                        "error": error_text,
                    }
                )
                crop_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "applied": False,
                        "steps": [],
                        "crop_rect_norm": None,
                        "reason": error_text,
                        "score": 0.0,
                        "confidence": "low",
                        "upload_key": None,
                    }
                )
                return

            all_indices = list(route_by_index)
            completed_manifest_indices: List[int] = []
            for idx in all_indices:
                upload_key = uploader.make_key(post_id, idx)
                if (
                    make_completed_output_token(upload_key)
                    in completed_output_tokens
                ):
                    completed_manifest_indices.append(idx)
                    local_skipped += 1
                    continue
                token = make_state_token(
                    uploader.destination_id, run_fingerprint, upload_key
                )
                already_uploaded = False
                if not args.force:
                    with state_lock:
                        already_uploaded = token in uploaded_state

                if already_uploaded:
                    local_skipped += 1
                    crop_logger.append(
                        {
                            "time": now_iso(),
                            "post_id": post_id,
                            "image_index": idx,
                            "image_id": f"{post_id}_{idx}",
                            "applied": False,
                            "steps": [],
                            "crop_rect_norm": None,
                            "reason": "历史状态已成功上传，跳过",
                            "score": 0.0,
                            "confidence": "low",
                            "upload_key": upload_key,
                        }
                    )
                else:
                    pending_indices.append(idx)

            if completed_manifest_indices:
                crop_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "applied": False,
                        "steps": [],
                        "crop_rect_norm": None,
                        "reason": "旧完成清单命中，保留现有对象且不覆盖",
                        "score": 0.0,
                        "confidence": "high",
                        "upload_key": None,
                        "skip_source": "completed_manifest",
                        "skipped_count": len(completed_manifest_indices),
                        "skipped_indices": completed_manifest_indices,
                    }
                )

            if not pending_indices:
                logging.debug("post=%s 全部已有完成记录，跳过", post_id)
                return

            sample_required_indices: List[int] = []
            for idx in (0, 1):
                row = sample_rows.get(idx)
                if row is not None and row.has_watermark and row.bboxes:
                    sample_required_indices.append(idx)
            missing_sample_routes = [
                idx for idx in sample_required_indices if idx not in route_by_index
            ]
            if missing_sample_routes:
                error_text = (
                    "水印检测样本在逐图路由中不存在，post 本轮零上传: "
                    f"missing_indices={missing_sample_routes}"
                )
                logging.error("post=%s %s", post_id, error_text)
                failed_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "stage": "image_routes",
                        "error": error_text,
                    }
                )
                local_failed = max(local_failed, image_count)
                return

            download_indices = sorted(
                set(pending_indices).union(set(sample_required_indices))
            )

            logging.debug(
                "post=%s downloaded_count=%d pending=%d samples=%d downloads=%d",
                post_id,
                image_count,
                len(pending_indices),
                len(sample_required_indices),
                len(download_indices),
            )
            if args.dry_run:
                logging.debug(
                    "[dry-run] post=%s downloads=%d",
                    post_id,
                    len(download_indices),
                )
                return

            image_bytes_map: Dict[int, bytes] = {}
            image_meta_by_index: Dict[int, ImageMeta] = {}
            download_iter = iter(download_indices)

            while True:
                while len(pending_downloads) < download_max_inflight:
                    if shutdown_event.is_set():
                        raise _ExecutorShuttingDown("下载执行器正在回收")
                    try:
                        idx = next(download_iter)
                    except StopIteration:
                        break

                    source_url = route_by_index[idx].source_url
                    assert source_url is not None
                    url = source_url
                    if shutdown_event.is_set():
                        raise _ExecutorShuttingDown("下载执行器正在回收")
                    try:
                        future = download_executor_local.submit(
                            download_client.download, url
                        )
                    except RuntimeError as exc:
                        if _is_executor_shutdown_error(exc):
                            raise _ExecutorShuttingDown("下载执行器已关闭") from exc
                        raise
                    pending_downloads[future] = idx

                if not pending_downloads:
                    break

                done, _ = wait(
                    list(pending_downloads.keys()), return_when=FIRST_COMPLETED
                )
                for future in done:
                    idx = pending_downloads.pop(future)
                    source_url = route_by_index[idx].source_url
                    assert source_url is not None
                    url = source_url
                    try:
                        payload, download_error = future.result()
                    except Exception as exc:
                        payload, download_error = None, str(exc)

                    if payload is None:
                        if idx in pending_indices:
                            local_failed += 1
                            failed_logger.append(
                                {
                                    "time": now_iso(),
                                    "post_id": post_id,
                                    "image_index": idx,
                                    "image_id": f"{post_id}_{idx}",
                                    "stage": "download",
                                    "error": f"下载失败: {url}, 错误: {download_error}",
                                }
                            )
                            crop_logger.append(
                                {
                                    "time": now_iso(),
                                    "post_id": post_id,
                                    "image_index": idx,
                                    "image_id": f"{post_id}_{idx}",
                                    "applied": False,
                                    "steps": [],
                                    "crop_rect_norm": None,
                                    "reason": "下载失败，无法处理",
                                    "score": 0.0,
                                    "confidence": "low",
                                    "upload_key": uploader.make_key(post_id, idx),
                                }
                            )
                        continue

                    try:
                        width, height = read_oriented_image_size(payload)
                    except Exception as exc:
                        if idx in pending_indices:
                            local_failed += 1
                            failed_logger.append(
                                {
                                    "time": now_iso(),
                                    "post_id": post_id,
                                    "image_index": idx,
                                    "image_id": f"{post_id}_{idx}",
                                    "stage": "decode",
                                    "error": f"读取图片失败: {exc}",
                                }
                            )
                            crop_logger.append(
                                {
                                    "time": now_iso(),
                                    "post_id": post_id,
                                    "image_index": idx,
                                    "image_id": f"{post_id}_{idx}",
                                    "applied": False,
                                    "steps": [],
                                    "crop_rect_norm": None,
                                    "reason": "读取图片失败，无法处理",
                                    "score": 0.0,
                                    "confidence": "low",
                                    "upload_key": uploader.make_key(post_id, idx),
                                }
                            )
                        continue

                    image_bytes_map[idx] = payload
                    if idx in pending_indices:
                        image_meta_by_index[idx] = ImageMeta(
                            image_id=f"{post_id}_{idx}", width=width, height=height
                        )

            missing_samples = missing_required_sample_indices(
                sample_required_indices, image_bytes_map
            )
            if missing_samples:
                error_text = (
                    "必需水印样本下载或解码失败，post 本轮零上传: "
                    f"missing_indices={missing_samples}"
                )
                logging.error("post=%s %s", post_id, error_text)
                local_failed = max(local_failed, len(pending_indices))
                failed_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "stage": "sample_policy",
                        "error": error_text,
                    }
                )
                crop_logger.append(
                    {
                        "time": now_iso(),
                        "post_id": post_id,
                        "image_index": None,
                        "image_id": None,
                        "applied": False,
                        "steps": [],
                        "crop_rect_norm": None,
                        "reason": error_text,
                        "score": 0.0,
                        "confidence": "low",
                        "upload_key": None,
                    }
                )
                return

            image_meta_list = [
                image_meta_by_index[idx]
                for idx in pending_indices
                if idx in image_meta_by_index
            ]
            if not image_meta_list:
                logging.warning(
                    "post=%s 无可处理图片（下载/解析均失败），跳过", post_id
                )
                return

            samples = build_sample_detections(post_id, sample_rows, image_bytes_map)
            policy, plans = infer_post_policy(
                samples=samples,
                all_images_meta=image_meta_list,
                keep_box=keep_box,
                cfg=cfg,
                post_id=post_id,
            )
            logging.debug(
                "post=%s policy: samples=%d confidence=%s notes=%s",
                post_id,
                policy.sample_count,
                policy.confidence,
                policy.notes,
            )

            if process_executor is None:
                return

            def drain_upload_futures(done_set: Set[Future]) -> None:
                nonlocal local_uploaded, local_failed
                for upload_future in done_set:
                    ctx = upload_futures.pop(upload_future)
                    try:
                        success, upload_key, upload_error = upload_future.result()
                    except Exception as exc:
                        success, upload_key, upload_error = (
                            False,
                            ctx["upload_key"],
                            str(exc),
                        )

                    crop_logger.append(
                        {
                            "time": now_iso(),
                            "post_id": ctx["post_id"],
                            "image_index": ctx["image_index"],
                            "image_id": ctx["image_id"],
                            "applied": ctx["applied_actual"],
                            "steps": ctx["steps"],
                            "crop_rect_norm": ctx["crop_rect_norm"],
                            "reason": ctx["plan_reason"]
                            if upload_error is None
                            else f"{ctx['plan_reason']}; 上传失败: {upload_error}",
                            "score": ctx["score"],
                            "confidence": ctx["confidence"],
                            "upload_key": upload_key,
                        }
                    )

                    if success:
                        local_uploaded += 1
                        success_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "upload_key": upload_key,
                                "bytes": len(ctx["payload"]),
                                "cropped": ctx["applied_actual"],
                                "r2_bucket": uploader.bucket,
                                "destination_id": uploader.destination_id,
                                "run_id": run_id,
                                "run_fingerprint": run_fingerprint,
                            }
                        )
                        state_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "upload_key": upload_key,
                                "r2_endpoint": uploader.endpoint,
                                "r2_bucket": uploader.bucket,
                                "destination_id": uploader.destination_id,
                                "run_id": run_id,
                                "run_fingerprint": run_fingerprint,
                            }
                        )
                        with state_lock:
                            uploaded_state.add(
                                make_state_token(
                                    uploader.destination_id,
                                    run_fingerprint,
                                    upload_key,
                                )
                            )
                    else:
                        local_failed += 1
                        failed_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "stage": "upload",
                                "error": upload_error or "上传失败",
                                "upload_key": upload_key,
                            }
                        )

            def drain_proc_futures(done_set: Set[Future]) -> None:
                nonlocal local_failed
                for proc_future in done_set:
                    ctx = proc_futures.pop(proc_future)
                    try:
                        proc_result = proc_future.result()
                    except Exception as exc:
                        proc_result = {
                            "ok": False,
                            "payload": None,
                            "applied": False,
                            "error": str(exc),
                        }

                    if not bool(proc_result.get("ok")):
                        local_failed += 1
                        error_msg = str(proc_result.get("error") or "裁切失败")
                        failed_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "stage": "crop",
                                "error": f"裁切失败: {error_msg}",
                            }
                        )
                        crop_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "applied": False,
                                "steps": ctx["steps"],
                                "crop_rect_norm": ctx["crop_rect_norm"],
                                "reason": f"裁切失败: {error_msg}",
                                "score": ctx["score"],
                                "confidence": ctx["confidence"],
                                "upload_key": ctx["upload_key"],
                            }
                        )
                        continue

                    out_payload = proc_result.get("payload")
                    if not isinstance(out_payload, bytes):
                        local_failed += 1
                        failed_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "stage": "crop",
                                "error": "裁切输出为空",
                            }
                        )
                        continue

                    upload_ctx = {
                        "post_id": ctx["post_id"],
                        "image_index": ctx["image_index"],
                        "image_id": ctx["image_id"],
                        "steps": ctx["steps"],
                        "crop_rect_norm": ctx["crop_rect_norm"],
                        "plan_reason": ctx["plan_reason"],
                        "score": ctx["score"],
                        "confidence": ctx["confidence"],
                        "upload_key": ctx["upload_key"],
                        "payload": out_payload,
                        "applied_actual": bool(proc_result.get("applied", False)),
                    }
                    if shutdown_event.is_set():
                        raise _ExecutorShuttingDown("上传执行器正在回收")
                    try:
                        upload_future = upload_executor_local.submit(
                            uploader.upload,
                            ctx["post_id"],
                            ctx["image_index"],
                            out_payload,
                            int(args.upload_retries),
                            "image/webp",
                        )
                    except RuntimeError as exc:
                        if _is_executor_shutdown_error(exc):
                            raise _ExecutorShuttingDown("上传执行器已关闭") from exc
                        raise
                    except Exception as exc:
                        local_failed += 1
                        failed_logger.append(
                            {
                                "time": now_iso(),
                                "post_id": ctx["post_id"],
                                "image_index": ctx["image_index"],
                                "image_id": ctx["image_id"],
                                "stage": "upload",
                                "error": f"提交上传任务失败: {exc}",
                                "upload_key": ctx["upload_key"],
                            }
                        )
                        continue
                    upload_futures[upload_future] = upload_ctx

                    while len(upload_futures) >= upload_max_inflight:
                        done_upload, _ = wait(
                            list(upload_futures.keys()), return_when=FIRST_COMPLETED
                        )
                        drain_upload_futures(done_upload)

            for idx in pending_indices:
                meta = image_meta_by_index.get(idx)
                payload = image_bytes_map.get(idx)
                if meta is None or payload is None:
                    continue

                image_id = meta.image_id
                plan = plans.get(image_id)
                if plan is None:
                    plan_applied = False
                    step_list: List[Dict[str, Any]] = []
                    rect_norm = None
                    plan_reason = "缺少裁切计划，按原图上传"
                    score_value = 0.0
                    confidence_value = "low"
                else:
                    plan_applied = bool(plan.applied)
                    step_list = [
                        {"direction": step.direction, "cut_ratio": step.cut_ratio}
                        for step in plan.steps
                    ]
                    rect_norm = list(plan.crop_rect_norm)
                    plan_reason = plan.reason
                    score_value = float(plan.score)
                    confidence_value = plan.confidence

                proc_task = {
                    "image_bytes": payload,
                    "plan_applied": plan_applied,
                    "crop_rect_norm": rect_norm,
                    "webp_quality": OUTPUT_WEBP_QUALITY,
                    "webp_method": OUTPUT_WEBP_METHOD,
                }
                proc_ctx = {
                    "post_id": post_id,
                    "image_index": idx,
                    "image_id": image_id,
                    "steps": step_list,
                    "crop_rect_norm": rect_norm,
                    "plan_reason": plan_reason,
                    "score": score_value,
                    "confidence": confidence_value,
                    "upload_key": uploader.make_key(post_id, idx),
                }

                while len(proc_futures) >= process_max_inflight:
                    done_proc, _ = wait(
                        list(proc_futures.keys()), return_when=FIRST_COMPLETED
                    )
                    drain_proc_futures(done_proc)

                if shutdown_event.is_set():
                    raise _ExecutorShuttingDown("裁切执行器正在回收")
                try:
                    proc_future = process_executor.submit(crop_encode_worker, proc_task)
                except RuntimeError as exc:
                    if _is_executor_shutdown_error(exc):
                        raise _ExecutorShuttingDown("裁切执行器已关闭") from exc
                    raise
                except Exception as exc:
                    local_failed += 1
                    failed_logger.append(
                        {
                            "time": now_iso(),
                            "post_id": post_id,
                            "image_index": idx,
                            "image_id": image_id,
                            "stage": "crop",
                            "error": f"提交裁切任务失败: {exc}",
                        }
                    )
                    continue
                proc_futures[proc_future] = proc_ctx

            while proc_futures:
                done_proc, _ = wait(
                    list(proc_futures.keys()), return_when=FIRST_COMPLETED
                )
                drain_proc_futures(done_proc)

            while upload_futures:
                done_upload, _ = wait(
                    list(upload_futures.keys()), return_when=FIRST_COMPLETED
                )
                drain_upload_futures(done_upload)
        except _ExecutorShuttingDown as exc:
            local_failed = max(local_failed, len(pending_indices) or 1)
            logging.warning("post=%s 执行器回收中，提前结束: %s", post_id, exc)
        except Exception as exc:
            local_failed = max(
                local_failed,
                max(1, len(pending_indices) - local_uploaded),
            )
            logging.exception("post=%s 处理异常", post_id)
            failed_logger.append(
                {
                    "time": now_iso(),
                    "post_id": post_id,
                    "image_index": None,
                    "image_id": None,
                    "stage": "post",
                    "error": f"post 处理异常: {exc}",
                }
            )
        finally:
            cancel_and_drain_future_maps(
                pending_downloads,
                proc_futures,
                upload_futures,
            )
            stats.add(
                uploaded=local_uploaded, failed=local_failed, skipped=local_skipped
            )

    total_candidate_posts = len(candidate_posts)
    progress_interval = (
        total_candidate_posts
        if total_candidate_posts < 50
        else max(50, total_candidate_posts // 20)
    )
    progress_time_interval = 30.0

    preflight_exception_cleanup()

    try:
        download_executor = ThreadPoolExecutor(max_workers=download_workers)
        upload_executor = ThreadPoolExecutor(max_workers=upload_workers)
        process_executor = (
            make_process_executor(process_workers)
            if not args.dry_run
            else None
        )
        post_executor = ThreadPoolExecutor(max_workers=post_workers)

        completed_posts = 0
        last_progress_time = time.monotonic()
        for post_future in iter_bounded_futures(
            post_executor,
            process_single_post,
            candidate_route_items,
            max_inflight=post_max_inflight,
        ):
            post_future.result()
            completed_posts += 1
            now = time.monotonic()
            if (
                completed_posts % progress_interval == 0
                or completed_posts == total_candidate_posts
                or now - last_progress_time >= progress_time_interval
            ):
                total_posts, total_uploaded, total_failed, total_skipped = (
                    stats.snapshot()
                )
                logging.info(
                    "进度: %d/%d post, 成功=%d 失败=%d 跳过=%d",
                    completed_posts,
                    total_candidate_posts,
                    total_uploaded,
                    total_failed,
                    total_skipped,
                )
                last_progress_time = now
    finally:
        shutdown_event.set()
        try:
            download_client.close()
        except Exception:
            logging.exception("关闭下载客户端失败")
        if post_executor is not None:
            post_executor.shutdown(wait=True)
        if download_executor is not None:
            download_executor.shutdown(wait=True)
        if upload_executor is not None:
            upload_executor.shutdown(wait=True)
        if process_executor is not None:
            process_executor.shutdown(wait=True)
        for logger in (crop_logger, success_logger, failed_logger, state_logger):
            logger.close()

    total_posts, total_uploaded, total_failed, total_skipped = stats.snapshot()

    logging.info(
        "处理完成: post=%d, 上传成功=%d, 失败=%d, 跳过=%d",
        total_posts,
        total_uploaded,
        total_failed,
        total_skipped,
    )
    return 2 if total_failed > 0 else 0


def main() -> None:
    """程序入口。"""
    args = parse_args()
    raise SystemExit(process_posts(args))


if __name__ == "__main__":
    main()
