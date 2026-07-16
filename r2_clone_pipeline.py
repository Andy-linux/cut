#!/usr/bin/env python3
"""Clone verified cut objects from an HTTP origin into a new R2 bucket."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import random
import re
import sqlite3
import statistics
import threading
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, ContextManager, Iterator, Mapping, Optional, cast
from urllib.parse import quote, urlsplit, urlunsplit

import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter


CUT_KEY_RE = re.compile(r"^cut/([^/]+)/([0-9]+)\.webp$")
CONCURRENCY_LEVELS = (
    8,
    16,
    24,
    32,
    48,
    64,
    96,
    128,
    160,
    192,
    224,
    256,
    320,
    384,
    448,
    512,
)
_HTTP_THREAD_LOCAL = threading.local()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class ManifestItem:
    post_id: str
    image_index: int
    image_name: str
    destination_key: str
    expected_bytes: int

    def source_url(self, source_base_url: str) -> str:
        return source_base_url.rstrip("/") + "/" + quote(
            self.destination_key, safe="/"
        )


@dataclass(frozen=True)
class CloneConfig:
    source_base_url: str
    destination_bucket: str
    run_id: str
    destination_id: str = "test-destination"
    download_retries: int = 4
    upload_retries: int = 4
    connect_timeout: float = 8.0
    read_timeout: float = 30.0
    retry_base: float = 0.5
    retry_jitter: float = 0.2
    chunk_size: int = 1024 * 1024
    r2_base_url: Optional[str] = None


@dataclass
class CloneResult:
    run_id: str
    post_id: str
    image_index: int
    image_name: str
    source_key: str
    source_url: str
    destination_bucket: str
    destination_key: str
    r2_base_url: Optional[str]
    r2_url: Optional[str]
    r2_sha256: Optional[str]
    content_md5: Optional[str]
    expected_bytes: int
    downloaded_bytes: int
    uploaded_bytes: int
    status: str
    etag: Optional[str]
    version_id: Optional[str]
    get_attempts: int
    put_attempts: int
    head_attempts: int
    started_at: str
    completed_at: str
    error: Optional[str]
    destination_id: str = ""
    source_size_mismatch: bool = False


@dataclass(frozen=True)
class WindowMetrics:
    completed: int
    failed: int
    throttled: int
    resets: int
    p95_seconds: float


@dataclass
class RunSummary:
    planned: int = 0
    submitted: int = 0
    skipped_state: int = 0
    verified: int = 0
    failed: int = 0


@dataclass(frozen=True)
class R2Credentials:
    account_id: str = field(repr=False)
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    bucket: str
    endpoint: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "endpoint", self.endpoint.rstrip("/"))


class AdaptiveConcurrency:
    """Deterministic concurrency ramp/backoff policy."""

    def __init__(self, start: int = 8, maximum: int = 128):
        levels = [level for level in CONCURRENCY_LEVELS if level <= maximum]
        if not levels:
            levels = [max(1, maximum)]
        if start not in levels:
            levels.append(start)
            levels.sort()
        self._levels = tuple(levels)
        self.current = start
        self._baseline_p95: Optional[float] = None

    def evaluate(self, metrics: WindowMetrics) -> int:
        attempts = metrics.completed + metrics.failed
        error_rate = (
            (metrics.failed + metrics.throttled + metrics.resets) / attempts
            if attempts > 0
            else 1.0
        )
        index = self._levels.index(self.current)
        latency_degraded = (
            self._baseline_p95 is not None
            and self._baseline_p95 > 0
            and metrics.p95_seconds > self._baseline_p95 * 1.5
        )
        if error_rate > 0.02 or latency_degraded:
            self.current = self._levels[max(0, index - 1)]
        elif metrics.completed >= 100 and error_rate < 0.005:
            self.current = self._levels[min(len(self._levels) - 1, index + 1)]
        if error_rate < 0.005 and not latency_degraded and metrics.p95_seconds > 0:
            self._baseline_p95 = (
                metrics.p95_seconds
                if self._baseline_p95 is None
                else self._baseline_p95 * 0.8 + metrics.p95_seconds * 0.2
            )
        return self.current


class AdaptiveLimiter:
    """Condition-based limiter whose concurrency can change at runtime."""

    def __init__(self, initial_limit: int):
        if initial_limit <= 0:
            raise ValueError("concurrency limit must be positive")
        self._limit = int(initial_limit)
        self._active = 0
        self._condition = threading.Condition()

    @property
    def limit(self) -> int:
        with self._condition:
            return self._limit

    @property
    def active(self) -> int:
        with self._condition:
            return self._active

    def set_limit(self, new_limit: int) -> None:
        if new_limit <= 0:
            raise ValueError("concurrency limit must be positive")
        with self._condition:
            self._limit = int(new_limit)
            self._condition.notify_all()

    @contextmanager
    def slot(self) -> Iterator[None]:
        with self._condition:
            while self._active >= self._limit:
                self._condition.wait()
            self._active += 1
        try:
            yield
        finally:
            with self._condition:
                self._active -= 1
                self._condition.notify_all()


class MemoryBudget:
    """Bound aggregate object bytes held by workers."""

    def __init__(self, maximum_bytes: int):
        if maximum_bytes <= 0:
            raise ValueError("memory budget must be positive")
        self.maximum_bytes = int(maximum_bytes)
        self._used = 0
        self._condition = threading.Condition()

    @contextmanager
    def reserve(self, byte_count: int) -> Iterator[None]:
        requested = int(byte_count)
        if requested <= 0:
            raise ValueError("reserved bytes must be positive")
        if requested > self.maximum_bytes:
            raise ValueError(
                f"object bytes {requested} exceed memory budget {self.maximum_bytes}"
            )
        with self._condition:
            while self._used + requested > self.maximum_bytes:
                self._condition.wait()
            self._used += requested
        try:
            yield
        finally:
            with self._condition:
                self._used -= requested
                self._condition.notify_all()


def build_destination_id(endpoint: str, account_id: str, bucket: str) -> str:
    parsed = urlsplit(endpoint.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("invalid R2 endpoint")
    normalized_endpoint = urlunsplit(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path.rstrip("/"),
            "",
            "",
        )
    )
    raw = f"{normalized_endpoint}\n{account_id.strip()}\n{bucket.strip()}".encode()
    return hashlib.sha256(raw).hexdigest()


def validate_manifest_item(record: Mapping[str, Any]) -> ManifestItem:
    post_id = str(record.get("post_id", "")).strip()
    try:
        image_index = int(cast(Any, record.get("image_index")))
        expected_bytes = int(cast(Any, record.get("bytes")))
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid cut key identity or bytes") from exc
    image_name = str(record.get("image_name", "")).strip()
    destination_key = str(record.get("new_r2_key", "")).strip()
    match = CUT_KEY_RE.fullmatch(destination_key)
    if (
        match is None
        or match.group(1) != post_id
        or int(match.group(2)) != image_index
        or image_name != f"{image_index}.webp"
        or expected_bytes <= 0
    ):
        raise ValueError(f"invalid cut key contract: {destination_key!r}")
    return ManifestItem(
        post_id=post_id,
        image_index=image_index,
        image_name=image_name,
        destination_key=destination_key,
        expected_bytes=expected_bytes,
    )


def load_r2_credentials(
    env_path: Path, *, expected_bucket: str
) -> R2Credentials:
    values: dict[str, str] = {}
    with Path(env_path).open("r", encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    required = (
        "R2_ACCOUNT_ID",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET",
        "R2_ENDPOINT",
    )
    missing = [key for key in required if not values.get(key)]
    if missing:
        raise ValueError("missing R2 credential fields: " + ", ".join(missing))
    bucket = values["R2_BUCKET"]
    if bucket != expected_bucket:
        raise ValueError(
            f"R2 bucket mismatch: actual={bucket!r}, expected={expected_bucket!r}"
        )
    return R2Credentials(
        account_id=values["R2_ACCOUNT_ID"],
        access_key_id=values["R2_ACCESS_KEY_ID"],
        secret_access_key=values["R2_SECRET_ACCESS_KEY"],
        bucket=bucket,
        endpoint=values["R2_ENDPOINT"],
    )


def iter_manifest_batches(
    manifest_path: Path,
    *,
    batch_size: int = 1000,
    max_objects: int = 0,
) -> Iterator[list[ManifestItem]]:
    if batch_size <= 0 or max_objects < 0:
        raise ValueError("invalid manifest batch limits")
    parquet_file = pq.ParquetFile(manifest_path)
    required = {"post_id", "image_index", "image_name", "new_r2_key", "bytes"}
    missing = required - set(parquet_file.schema_arrow.names)
    if missing:
        raise ValueError("manifest missing columns: " + ", ".join(sorted(missing)))
    emitted = 0
    columns = ["post_id", "image_index", "image_name", "new_r2_key", "bytes"]
    for record_batch in parquet_file.iter_batches(
        batch_size=batch_size,
        columns=columns,
    ):
        items: list[ManifestItem] = []
        for record in record_batch.to_pylist():
            if max_objects and emitted >= max_objects:
                break
            items.append(validate_manifest_item(record))
            emitted += 1
        if items:
            yield items
        if max_objects and emitted >= max_objects:
            break


def preflight_destination(
    r2_client: Any,
    *,
    credentials: R2Credentials,
    expected_bucket: str,
    known_completed_keys: set[str] | Callable[[str], bool],
) -> dict[str, Any]:
    if credentials.bucket != expected_bucket:
        raise ValueError(
            "R2 bucket mismatch: "
            f"actual={credentials.bucket!r}, expected={expected_bucket!r}"
        )
    r2_client.head_bucket(Bucket=credentials.bucket)
    listing = r2_client.list_objects_v2(
        Bucket=credentials.bucket,
        Prefix="cut/",
        MaxKeys=1,
    )
    contents = listing.get("Contents") or []
    existing_key = str(contents[0]["Key"]) if contents else None
    if callable(known_completed_keys):
        existing_is_known = bool(known_completed_keys(existing_key)) if existing_key else False
    else:
        existing_is_known = existing_key in known_completed_keys if existing_key else False
    return {
        "bucket": credentials.bucket,
        "endpoint": credentials.endpoint,
        "existing_cut_key": existing_key,
        "existing_is_known": existing_is_known,
    }


def build_r2_urls(presigned_url: str, object_key: str) -> tuple[str, str]:
    """Strip signing data and derive the actual HTTP base/object URL."""
    parsed = urlsplit(presigned_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("presigned R2 URL is not HTTP(S)")
    encoded_key = quote(object_key, safe="/")
    if not parsed.path.endswith(encoded_key):
        raise ValueError("presigned R2 URL does not end with the object key")
    base_path = parsed.path[: -len(encoded_key)]
    if not base_path.endswith("/"):
        base_path += "/"
    base_url = urlunsplit((parsed.scheme, parsed.netloc, base_path, "", ""))
    object_url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))
    return base_url, object_url


def compute_hashes(payload: bytes) -> tuple[str, str]:
    sha256_hex = hashlib.sha256(payload).hexdigest()
    md5_digest = hashlib.md5(payload).digest()
    return sha256_hex, base64.b64encode(md5_digest).decode("ascii")


def retry_delay(
    base: float,
    attempt: int,
    jitter: float,
    *,
    random_uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    return max(0.0, base) * (2**attempt) + random_uniform(0.0, max(0.0, jitter))


def pooled_http_get(*args: Any, **kwargs: Any) -> ContextManager[Any]:
    session = getattr(_HTTP_THREAD_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        adapter = HTTPAdapter(pool_connections=2, pool_maxsize=2, max_retries=0)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({"User-Agent": "pornpics-r2-clone/1.0"})
        _HTTP_THREAD_LOCAL.session = session
    return session.get(*args, **kwargs)


def _failed_result(
    item: ManifestItem,
    config: CloneConfig,
    started_at: str,
    source_url: str,
    error: str,
    *,
    r2_base_url: Optional[str] = None,
    r2_url: Optional[str] = None,
    r2_sha256: Optional[str] = None,
    content_md5: Optional[str] = None,
    downloaded_bytes: int = 0,
    uploaded_bytes: int = 0,
    get_attempts: int = 0,
    put_attempts: int = 0,
    head_attempts: int = 0,
    source_size_mismatch: bool = False,
) -> CloneResult:
    return CloneResult(
        run_id=config.run_id,
        post_id=item.post_id,
        image_index=item.image_index,
        image_name=item.image_name,
        source_key=item.destination_key,
        source_url=source_url,
        destination_bucket=config.destination_bucket,
        destination_key=item.destination_key,
        r2_base_url=r2_base_url,
        r2_url=r2_url,
        r2_sha256=r2_sha256,
        content_md5=content_md5,
        expected_bytes=item.expected_bytes,
        downloaded_bytes=downloaded_bytes,
        uploaded_bytes=uploaded_bytes,
        status="failed",
        etag=None,
        version_id=None,
        get_attempts=get_attempts,
        put_attempts=put_attempts,
        head_attempts=head_attempts,
        started_at=started_at,
        completed_at=utc_now(),
        error=error,
        destination_id=config.destination_id,
        source_size_mismatch=source_size_mismatch,
    )


def _is_not_found_error(exc: Exception) -> bool:
    status, code = _error_status_code(exc)
    return status == 404 or code in {"404", "NoSuchKey", "NotFound"}


def _error_status_code(exc: Exception) -> tuple[Optional[int], str]:
    response = getattr(exc, "response", None)
    if not isinstance(response, Mapping):
        return None, ""
    metadata = response.get("ResponseMetadata") or {}
    error = response.get("Error") or {}
    status = metadata.get("HTTPStatusCode") if isinstance(metadata, Mapping) else None
    code = str(error.get("Code", "")) if isinstance(error, Mapping) else ""
    try:
        normalized_status = int(status) if status is not None else None
    except (TypeError, ValueError):
        normalized_status = None
    return normalized_status, code


def _is_precondition_failed(exc: Exception) -> bool:
    status, code = _error_status_code(exc)
    return status == 412 or code in {"412", "PreconditionFailed"}


def _head_with_retries(
    r2_client: Any,
    *,
    bucket: str,
    key: str,
    retries: int,
    retry_base: float,
    retry_jitter: float,
    sleep: Callable[[float], None],
) -> tuple[Optional[Mapping[str, Any]], int, bool, Optional[str]]:
    last_error: Optional[str] = None
    for attempt in range(retries + 1):
        attempts = attempt + 1
        try:
            response = r2_client.head_object(Bucket=bucket, Key=key)
            return response, attempts, False, None
        except Exception as exc:
            if _is_not_found_error(exc):
                return None, attempts, True, None
            last_error = str(exc)
            if attempt < retries:
                sleep(retry_delay(retry_base, attempt, retry_jitter))
    return None, retries + 1, False, last_error or "R2 HEAD failed"


def clone_object(
    item: ManifestItem,
    *,
    config: CloneConfig,
    r2_client: Any,
    memory_budget: MemoryBudget,
    http_get: Callable[..., ContextManager[Any]] = requests.get,
    sleep: Callable[[float], None] = time.sleep,
) -> CloneResult:
    """Clone one object through bounded RAM and verify it with R2 HEAD."""
    started_at = utc_now()
    source_url = item.source_url(config.source_base_url)
    if config.r2_base_url:
        r2_base_url = config.r2_base_url.rstrip("/") + "/"
        r2_url = r2_base_url + quote(item.destination_key, safe="/")
    else:
        presigned = r2_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": config.destination_bucket, "Key": item.destination_key},
            ExpiresIn=3600,
        )
        r2_base_url, r2_url = build_r2_urls(presigned, item.destination_key)
    get_attempts = 0
    put_attempts = 0
    head_attempts = 0
    downloaded_bytes = 0
    uploaded_bytes = 0
    r2_sha256: Optional[str] = None
    content_md5: Optional[str] = None
    source_size_mismatch = False

    try:
        with ExitStack() as memory_reservations:
            payload: Optional[bytes] = None
            last_get_error = "download failed"
            for attempt in range(config.download_retries + 1):
                get_attempts = attempt + 1
                try:
                    with http_get(
                        source_url,
                        timeout=(config.connect_timeout, config.read_timeout),
                        stream=True,
                        allow_redirects=True,
                    ) as response:
                        if int(response.status_code) != 200:
                            raise ValueError(f"HTTP status {response.status_code}")
                        content_type = str(response.headers.get("Content-Type", ""))
                        if not content_type.lower().startswith("image/webp"):
                            raise ValueError(f"unexpected content type {content_type!r}")
                        content_length = response.headers.get("Content-Length")
                        declared_bytes = (
                            int(content_length) if content_length is not None else None
                        )
                        if declared_bytes is not None and declared_bytes <= 0:
                            raise ValueError("invalid source Content-Length")
                        reserved_payload_bytes = declared_bytes or item.expected_bytes
                        with ExitStack() as attempt_reservation:
                            attempt_reservation.enter_context(
                                memory_budget.reserve(reserved_payload_bytes * 2)
                            )
                            buffer = bytearray()
                            for chunk in response.iter_content(config.chunk_size):
                                if not chunk:
                                    continue
                                buffer.extend(chunk)
                                if len(buffer) > reserved_payload_bytes:
                                    raise ValueError(
                                        "download length exceeds reserved bytes"
                                    )
                            if (
                                declared_bytes is not None
                                and len(buffer) != declared_bytes
                            ):
                                raise ValueError(
                                    "response body length mismatch: "
                                    f"declared={declared_bytes}, actual={len(buffer)}"
                                )
                            payload = bytes(buffer)
                            memory_reservations.enter_context(
                                attempt_reservation.pop_all()
                            )
                        break
                except Exception as exc:
                    last_get_error = str(exc)
                    if attempt < config.download_retries:
                        sleep(
                            retry_delay(
                                config.retry_base,
                                attempt,
                                config.retry_jitter,
                            )
                        )
            if payload is None:
                return _failed_result(
                    item,
                    config,
                    started_at,
                    source_url,
                    last_get_error,
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    get_attempts=get_attempts,
                )
            downloaded_bytes = len(payload)
            source_size_mismatch = downloaded_bytes != item.expected_bytes
            if not (
                payload.startswith(b"RIFF")
                and len(payload) >= 12
                and payload[8:12] == b"WEBP"
            ):
                return _failed_result(
                    item,
                    config,
                    started_at,
                    source_url,
                    "invalid WebP magic",
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    downloaded_bytes=len(payload),
                    get_attempts=get_attempts,
                    source_size_mismatch=source_size_mismatch,
                )

            r2_sha256, content_md5 = compute_hashes(payload)

            put_response: Optional[Mapping[str, Any]] = None
            destination_preexisted = False
            last_put_error = "upload failed"
            for attempt in range(config.upload_retries + 1):
                put_attempts = attempt + 1
                try:
                    put_response = r2_client.put_object(
                        Bucket=config.destination_bucket,
                        Key=item.destination_key,
                        Body=payload,
                        ContentLength=len(payload),
                        ContentType="image/webp",
                        ContentMD5=content_md5,
                        IfNoneMatch="*",
                        Metadata={
                            "sha256": r2_sha256,
                            "source-key": item.destination_key,
                            "run-id": config.run_id,
                            "manifest-bytes": str(item.expected_bytes),
                            "source-size-mismatch": str(source_size_mismatch).lower(),
                        },
                    )
                    break
                except Exception as exc:
                    last_put_error = str(exc)
                    if _is_precondition_failed(exc):
                        destination_preexisted = True
                        break
                    if attempt < config.upload_retries:
                        sleep(
                            retry_delay(
                                config.retry_base,
                                attempt,
                                config.retry_jitter,
                            )
                        )
            if put_response is None and not destination_preexisted:
                return _failed_result(
                    item,
                    config,
                    started_at,
                    source_url,
                    last_put_error,
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    r2_sha256=r2_sha256,
                    content_md5=content_md5,
                    downloaded_bytes=len(payload),
                    get_attempts=get_attempts,
                    put_attempts=put_attempts,
                    source_size_mismatch=source_size_mismatch,
                )
            uploaded_bytes = 0 if destination_preexisted else len(payload)
            head, attempts, not_found, last_head_error = _head_with_retries(
                r2_client,
                bucket=config.destination_bucket,
                key=item.destination_key,
                retries=config.upload_retries,
                retry_base=config.retry_base,
                retry_jitter=config.retry_jitter,
                sleep=sleep,
            )
            head_attempts += attempts
            if head is None:
                return _failed_result(
                    item,
                    config,
                    started_at,
                    source_url,
                    last_head_error
                    or ("R2 object missing after PUT" if not_found else "R2 HEAD failed"),
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    r2_sha256=r2_sha256,
                    content_md5=content_md5,
                    downloaded_bytes=downloaded_bytes,
                    uploaded_bytes=uploaded_bytes,
                    get_attempts=get_attempts,
                    put_attempts=put_attempts,
                    head_attempts=head_attempts,
                    source_size_mismatch=source_size_mismatch,
                )
            metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
            if int(head.get("ContentLength", -1)) != len(payload) or metadata.get(
                "sha256"
            ) != r2_sha256:
                error_prefix = (
                    "existing R2 object conflict"
                    if destination_preexisted
                    else "R2 HEAD verification failed"
                )
                return _failed_result(
                    item,
                    config,
                    started_at,
                    source_url,
                    f"{error_prefix}: length or sha256 metadata mismatch",
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    r2_sha256=r2_sha256,
                    content_md5=content_md5,
                    downloaded_bytes=downloaded_bytes,
                    uploaded_bytes=uploaded_bytes,
                    get_attempts=get_attempts,
                    put_attempts=put_attempts,
                    head_attempts=head_attempts,
                    source_size_mismatch=source_size_mismatch,
                )

            if destination_preexisted:
                return CloneResult(
                    run_id=config.run_id,
                    post_id=item.post_id,
                    image_index=item.image_index,
                    image_name=item.image_name,
                    source_key=item.destination_key,
                    source_url=source_url,
                    destination_bucket=config.destination_bucket,
                    destination_key=item.destination_key,
                    r2_base_url=r2_base_url,
                    r2_url=r2_url,
                    r2_sha256=r2_sha256,
                    content_md5=content_md5,
                    expected_bytes=item.expected_bytes,
                    downloaded_bytes=downloaded_bytes,
                    uploaded_bytes=0,
                    status="skipped_existing",
                    etag=str(head.get("ETag") or "") or None,
                    version_id=str(head.get("VersionId") or "") or None,
                    get_attempts=get_attempts,
                    put_attempts=put_attempts,
                    head_attempts=head_attempts,
                    started_at=started_at,
                    completed_at=utc_now(),
                    error=None,
                    destination_id=config.destination_id,
                    source_size_mismatch=source_size_mismatch,
                )

            assert put_response is not None
            return CloneResult(
                run_id=config.run_id,
                post_id=item.post_id,
                image_index=item.image_index,
                image_name=item.image_name,
                source_key=item.destination_key,
                source_url=source_url,
                destination_bucket=config.destination_bucket,
                destination_key=item.destination_key,
                r2_base_url=r2_base_url,
                r2_url=r2_url,
                r2_sha256=r2_sha256,
                content_md5=content_md5,
                expected_bytes=item.expected_bytes,
                downloaded_bytes=len(payload),
                uploaded_bytes=len(payload),
                status="verified",
                etag=str(head.get("ETag") or put_response.get("ETag") or "") or None,
                version_id=str(
                    head.get("VersionId") or put_response.get("VersionId") or ""
                )
                or None,
                get_attempts=get_attempts,
                put_attempts=put_attempts,
                head_attempts=head_attempts,
                started_at=started_at,
                completed_at=utc_now(),
                error=None,
                destination_id=config.destination_id,
                source_size_mismatch=source_size_mismatch,
            )
    except Exception as exc:
        return _failed_result(
            item,
            config,
            started_at,
            source_url,
            str(exc),
            r2_base_url=r2_base_url,
            r2_url=r2_url,
            r2_sha256=r2_sha256,
            content_md5=content_md5,
            downloaded_bytes=downloaded_bytes,
            uploaded_bytes=uploaded_bytes,
            get_attempts=get_attempts,
            put_attempts=put_attempts,
            head_attempts=head_attempts,
            source_size_mismatch=source_size_mismatch,
        )


class CloneStateStore:
    """SQLite WAL state for resumable multi-million object clones."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self.path)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=NORMAL")
        self._create_schema()

    def _create_schema(self) -> None:
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                destination_id TEXT NOT NULL,
                manifest_path TEXT NOT NULL,
                manifest_sha256 TEXT NOT NULL,
                planned_objects INTEGER NOT NULL,
                source_base_url TEXT NOT NULL,
                destination_bucket TEXT NOT NULL,
                destination_endpoint TEXT NOT NULL,
                r2_base_url TEXT,
                status TEXT NOT NULL DEFAULT 'running',
                submitted INTEGER NOT NULL DEFAULT 0,
                skipped_state INTEGER NOT NULL DEFAULT 0,
                verified INTEGER NOT NULL DEFAULT 0,
                failed INTEGER NOT NULL DEFAULT 0,
                started_at TEXT NOT NULL,
                last_heartbeat TEXT NOT NULL,
                completed_at TEXT,
                error TEXT
            );
            CREATE TABLE IF NOT EXISTS objects (
                destination_id TEXT NOT NULL,
                destination_bucket TEXT NOT NULL,
                destination_key TEXT NOT NULL,
                run_id TEXT NOT NULL,
                post_id TEXT NOT NULL,
                image_index INTEGER NOT NULL,
                image_name TEXT NOT NULL,
                source_key TEXT NOT NULL,
                source_url TEXT NOT NULL,
                r2_base_url TEXT,
                r2_url TEXT,
                r2_sha256 TEXT,
                content_md5 TEXT,
                expected_bytes INTEGER NOT NULL,
                downloaded_bytes INTEGER NOT NULL,
                uploaded_bytes INTEGER NOT NULL,
                source_size_mismatch INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                etag TEXT,
                version_id TEXT,
                get_attempts INTEGER NOT NULL,
                put_attempts INTEGER NOT NULL,
                head_attempts INTEGER NOT NULL,
                started_at TEXT NOT NULL,
                completed_at TEXT NOT NULL,
                error TEXT,
                PRIMARY KEY (destination_id, destination_key)
            );
            CREATE INDEX IF NOT EXISTS idx_objects_status ON objects(status);
            CREATE TABLE IF NOT EXISTS concurrency_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                event_time TEXT NOT NULL,
                previous_concurrency INTEGER NOT NULL,
                current_concurrency INTEGER NOT NULL,
                completed INTEGER NOT NULL,
                failed INTEGER NOT NULL,
                throttled INTEGER NOT NULL,
                resets INTEGER NOT NULL,
                p95_seconds REAL NOT NULL
            );
            """
        )
        run_columns = {
            str(row[1])
            for row in self._connection.execute("PRAGMA table_info(runs)").fetchall()
        }
        if "last_heartbeat" not in run_columns:
            self._connection.execute(
                "ALTER TABLE runs ADD COLUMN last_heartbeat TEXT NOT NULL DEFAULT ''"
            )
            self._connection.execute(
                "UPDATE runs SET last_heartbeat = COALESCE(completed_at, started_at, '')"
            )
        object_columns = {
            str(row[1])
            for row in self._connection.execute("PRAGMA table_info(objects)").fetchall()
        }
        if "source_size_mismatch" not in object_columns:
            self._connection.execute(
                """
                ALTER TABLE objects
                ADD COLUMN source_size_mismatch INTEGER NOT NULL DEFAULT 0
                """
            )
        self._connection.commit()

    def start_run(
        self,
        *,
        run_id: str,
        manifest_path: str,
        manifest_sha256: str,
        planned_objects: int,
        source_base_url: str,
        destination_bucket: str,
        destination_endpoint: str,
        destination_id: str = "",
    ) -> None:
        existing = self._connection.execute(
            """
            SELECT destination_id, manifest_path, manifest_sha256, planned_objects,
                   source_base_url, destination_bucket, destination_endpoint
            FROM runs WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()
        expected_identity = (
            destination_id,
            manifest_path,
            manifest_sha256,
            int(planned_objects),
            source_base_url,
            destination_bucket,
            destination_endpoint,
        )
        if existing is not None and tuple(existing) != expected_identity:
            raise ValueError(
                "run identity mismatch for existing run_id; use a new run_id"
            )
        self._connection.execute(
            """
            INSERT INTO runs (
                run_id, destination_id, manifest_path, manifest_sha256, planned_objects,
                source_base_url, destination_bucket, destination_endpoint, started_at,
                last_heartbeat
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                destination_id=excluded.destination_id,
                manifest_path=excluded.manifest_path,
                manifest_sha256=excluded.manifest_sha256,
                planned_objects=excluded.planned_objects,
                source_base_url=excluded.source_base_url,
                destination_bucket=excluded.destination_bucket,
                destination_endpoint=excluded.destination_endpoint,
                status='running',
                completed_at=NULL,
                error=NULL,
                last_heartbeat=excluded.last_heartbeat
            """,
            (
                run_id,
                destination_id,
                manifest_path,
                manifest_sha256,
                int(planned_objects),
                source_base_url,
                destination_bucket,
                destination_endpoint,
                utc_now(),
                utc_now(),
            ),
        )
        self._connection.commit()

    def set_run_r2_base_url(self, run_id: str, r2_base_url: str) -> None:
        self._connection.execute(
            "UPDATE runs SET r2_base_url = ?, last_heartbeat = ? WHERE run_id = ?",
            (r2_base_url, utc_now(), run_id),
        )
        self._connection.commit()

    def record_concurrency_event(
        self,
        *,
        run_id: str,
        previous: int,
        current: int,
        metrics: WindowMetrics,
    ) -> None:
        self._connection.execute(
            """
            INSERT INTO concurrency_events (
                run_id, event_time, previous_concurrency, current_concurrency,
                completed, failed, throttled, resets, p95_seconds
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                utc_now(),
                previous,
                current,
                metrics.completed,
                metrics.failed,
                metrics.throttled,
                metrics.resets,
                metrics.p95_seconds,
            ),
        )
        self._connection.execute(
            "UPDATE runs SET last_heartbeat = ? WHERE run_id = ?",
            (utc_now(), run_id),
        )
        self._connection.commit()

    def finish_run(
        self,
        run_id: str,
        summary: RunSummary,
        *,
        status: str,
        error: Optional[str] = None,
    ) -> None:
        self._connection.execute(
            """
            UPDATE runs SET
                status = ?, submitted = ?, skipped_state = ?, verified = ?,
                failed = ?, completed_at = ?, last_heartbeat = ?, error = ?
            WHERE run_id = ?
            """,
            (
                status,
                summary.submitted,
                summary.skipped_state,
                summary.verified,
                summary.failed,
                utc_now(),
                utc_now(),
                error,
                run_id,
            ),
        )
        self._connection.commit()

    def get_run(self, run_id: str) -> Optional[sqlite3.Row]:
        return self._connection.execute(
            "SELECT * FROM runs WHERE run_id = ?", (run_id,)
        ).fetchone()

    def update_run_progress(self, run_id: str, summary: RunSummary) -> None:
        self._connection.execute(
            """
            UPDATE runs SET
                submitted = ?, skipped_state = ?, verified = ?, failed = ?,
                last_heartbeat = ?
            WHERE run_id = ?
            """,
            (
                summary.submitted,
                summary.skipped_state,
                summary.verified,
                summary.failed,
                utc_now(),
                run_id,
            ),
        )
        self._connection.commit()

    def get_run_summary(self, run_id: str, *, planned: int) -> RunSummary:
        row = self.get_run(run_id)
        if row is None:
            raise ValueError(f"run not found: {run_id!r}")
        return RunSummary(
            planned=int(planned),
            submitted=int(row["submitted"]),
            skipped_state=int(row["skipped_state"]),
            verified=int(row["verified"]),
            failed=int(row["failed"]),
        )

    def get_concurrency_events(self, run_id: str) -> list[sqlite3.Row]:
        return self._connection.execute(
            "SELECT * FROM concurrency_events WHERE run_id = ? ORDER BY id",
            (run_id,),
        ).fetchall()

    def record_results(self, results: list[CloneResult]) -> None:
        if not results:
            return
        records = [asdict(result) for result in results]
        columns = list(records[0])
        placeholders = ",".join("?" for _ in columns)
        updates = ",".join(
            f"{column}=excluded.{column}"
            for column in columns
            if column not in {"destination_id", "destination_key"}
        )
        self._connection.executemany(
            f"""
            INSERT INTO objects ({','.join(columns)}) VALUES ({placeholders})
            ON CONFLICT(destination_id, destination_key) DO UPDATE SET {updates}
            """,
            [tuple(record[column] for column in columns) for record in records],
        )
        heartbeat = utc_now()
        self._connection.executemany(
            "UPDATE runs SET last_heartbeat = ? WHERE run_id = ?",
            [(heartbeat, run_id) for run_id in sorted({r.run_id for r in results})],
        )
        self._connection.commit()

    def record_result(self, result: CloneResult) -> None:
        self.record_results([result])

    def get_object(
        self, destination_key: str, *, destination_id: str
    ) -> Optional[sqlite3.Row]:
        return self._connection.execute(
            "SELECT * FROM objects WHERE destination_id = ? AND destination_key = ?",
            (destination_id, destination_key),
        ).fetchone()

    def completed_keys(
        self, keys: list[str], *, destination_id: str
    ) -> set[str]:
        completed: set[str] = set()
        for start in range(0, len(keys), 500):
            chunk = keys[start : start + 500]
            if not chunk:
                continue
            placeholders = ",".join("?" for _ in chunk)
            rows = self._connection.execute(
                f"""
                SELECT destination_key FROM objects
                WHERE destination_id = ?
                  AND destination_key IN ({placeholders})
                  AND status IN ('verified', 'skipped_existing')
                """,
                [destination_id, *chunk],
            ).fetchall()
            completed.update(str(row[0]) for row in rows)
        return completed

    def close(self) -> None:
        self._connection.close()


def run_clone(
    *,
    manifest_path: Path,
    state_store: CloneStateStore,
    config: CloneConfig,
    r2_client: Any,
    memory_budget: MemoryBudget,
    start_concurrency: int,
    max_concurrency: int,
    manifest_batch_size: int = 1000,
    max_objects: int = 0,
    clone_func: Callable[..., CloneResult] = clone_object,
    http_get: Callable[..., ContextManager[Any]] = pooled_http_get,
    ramp_interval_seconds: float = 60.0,
) -> RunSummary:
    """Stream a manifest through a bounded, adaptively limited worker pool."""
    if start_concurrency <= 0 or max_concurrency < start_concurrency:
        raise ValueError("invalid concurrency bounds")
    summary = RunSummary()
    limiter = AdaptiveLimiter(start_concurrency)
    controller = AdaptiveConcurrency(start=start_concurrency, maximum=max_concurrency)
    pending: dict[Future[tuple[CloneResult, float]], ManifestItem] = {}
    window_latencies: list[float] = []
    window_completed = 0
    window_failed = 0
    window_throttled = 0
    window_resets = 0
    last_ramp = time.monotonic()
    last_state_flush = time.monotonic()
    last_progress_count = 0
    state_buffer: list[CloneResult] = []
    max_pending = max(max_concurrency * 4, start_concurrency)

    def worker(item: ManifestItem) -> tuple[CloneResult, float]:
        with limiter.slot():
            started = time.monotonic()
            result = clone_func(
                item,
                config=config,
                r2_client=r2_client,
                memory_budget=memory_budget,
                http_get=http_get,
            )
        return result, time.monotonic() - started

    def drain(done: set[Future[tuple[CloneResult, float]]]) -> None:
        nonlocal window_completed, window_failed, window_throttled, window_resets
        nonlocal last_ramp, window_latencies, last_state_flush, last_progress_count
        results: list[CloneResult] = []
        for future in done:
            item = pending.pop(future)
            try:
                result, elapsed = future.result()
            except Exception as exc:
                result = _failed_result(
                    item,
                    config,
                    utc_now(),
                    item.source_url(config.source_base_url),
                    f"worker exception: {exc}",
                )
                elapsed = 0.0
            results.append(result)
            window_latencies.append(elapsed)
            if result.status in {"verified", "skipped_existing"}:
                summary.verified += 1
                window_completed += 1
            else:
                summary.failed += 1
                window_failed += 1
                error_text = (result.error or "").lower()
                window_throttled += int("429" in error_text or "throttl" in error_text)
                window_resets += int("reset" in error_text or "10054" in error_text)
        state_buffer.extend(results)
        now = time.monotonic()
        if len(state_buffer) >= 100 or now - last_state_flush >= 1.0:
            state_store.record_results(state_buffer)
            state_buffer.clear()
            state_store.update_run_progress(config.run_id, summary)
            last_state_flush = now

        completed_total = summary.verified + summary.failed
        if completed_total - last_progress_count >= 1000:
            logging.info(
                "克隆进度: planned=%d submitted=%d completed=%d verified=%d failed=%d skipped=%d concurrency=%d",
                summary.planned,
                summary.submitted,
                completed_total,
                summary.verified,
                summary.failed,
                summary.skipped_state,
                limiter.limit,
            )
            last_progress_count = completed_total

        window_attempts = window_completed + window_failed
        if window_attempts and (
            now - last_ramp >= ramp_interval_seconds or window_attempts >= 5000
        ):
            p95 = (
                statistics.quantiles(window_latencies, n=20)[-1]
                if len(window_latencies) >= 20
                else max(window_latencies, default=0.0)
            )
            previous = limiter.limit
            metrics = WindowMetrics(
                completed=window_completed,
                failed=window_failed,
                throttled=window_throttled,
                resets=window_resets,
                p95_seconds=p95,
            )
            current = controller.evaluate(metrics)
            limiter.set_limit(current)
            state_store.record_concurrency_event(
                run_id=config.run_id,
                previous=previous,
                current=current,
                metrics=metrics,
            )
            logging.info(
                "并发窗口: previous=%d current=%d completed=%d failed=%d p95=%.3fs",
                previous,
                current,
                window_completed,
                window_failed,
                p95,
            )
            window_latencies = []
            window_completed = 0
            window_failed = 0
            window_throttled = 0
            window_resets = 0
            last_ramp = now

    with ThreadPoolExecutor(max_workers=max_concurrency) as executor:
        for batch in iter_manifest_batches(
            manifest_path,
            batch_size=manifest_batch_size,
            max_objects=max_objects,
        ):
            summary.planned += len(batch)
            keys = [item.destination_key for item in batch]
            completed = state_store.completed_keys(
                keys,
                destination_id=config.destination_id,
            )
            for item in batch:
                if item.destination_key in completed:
                    summary.skipped_state += 1
                    continue
                while len(pending) >= max_pending:
                    done, _ = wait(set(pending), return_when=FIRST_COMPLETED)
                    drain(done)
                pending[executor.submit(worker, item)] = item
                summary.submitted += 1
            state_store.update_run_progress(config.run_id, summary)

        while pending:
            done, _ = wait(set(pending), return_when=FIRST_COMPLETED)
            drain(done)

    state_store.record_results(state_buffer)
    state_store.update_run_progress(config.run_id, summary)
    return summary


def manifest_identity(manifest_path: Path) -> dict[str, Any]:
    path = Path(manifest_path).resolve()
    parquet_file = pq.ParquetFile(path)
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return {
        "path": str(path),
        "rows": int(parquet_file.metadata.num_rows),
        "sha256": digest.hexdigest(),
        "size_bytes": path.stat().st_size,
    }


def validate_production_contract(
    *,
    identity: Mapping[str, Any],
    actual_run_id: str,
    actual_source_base_url: str,
    actual_bucket: str,
    expected_run_id: str,
    expected_manifest_sha256: str,
    expected_manifest_rows: int,
    expected_source_base_url: str,
    expected_bucket: str,
    confirm_write: bool,
) -> None:
    if not confirm_write:
        raise ValueError("production upload requires --confirm-write")
    if actual_run_id != expected_run_id:
        raise ValueError("run ID does not match independent confirmation")
    if str(identity.get("sha256", "")) != expected_manifest_sha256:
        raise ValueError("manifest sha256 does not match independent confirmation")
    if int(identity.get("rows", -1)) != int(expected_manifest_rows):
        raise ValueError("manifest row count does not match independent confirmation")
    normalized_actual_source = actual_source_base_url.rstrip("/") + "/"
    normalized_expected_source = expected_source_base_url.rstrip("/") + "/"
    if normalized_actual_source != normalized_expected_source:
        raise ValueError("source base URL does not match independent confirmation")
    if actual_bucket != expected_bucket:
        raise ValueError("destination bucket does not match independent confirmation")


def create_r2_client(
    credentials: R2Credentials, *, max_pool_connections: int
) -> Any:
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=credentials.endpoint,
        aws_access_key_id=credentials.access_key_id,
        aws_secret_access_key=credentials.secret_access_key,
        region_name="auto",
        config=Config(
            max_pool_connections=max_pool_connections,
            retries={"max_attempts": 1, "mode": "standard"},
            signature_version="s3v4",
        ),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Clone verified PornStars cut objects into a new R2 bucket"
    )
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--state-db", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected-run-id")
    parser.add_argument("--expected-bucket", required=True)
    parser.add_argument("--expected-manifest-sha256")
    parser.add_argument("--expected-manifest-rows", type=int)
    parser.add_argument("--expected-source-base-url")
    parser.add_argument(
        "--source-base-url",
        default="https://pornstar-data.mikolab.bid/",
    )
    parser.add_argument("--max-objects", type=int, default=0)
    parser.add_argument("--manifest-batch-size", type=int, default=1000)
    parser.add_argument("--start-concurrency", type=int, default=8)
    parser.add_argument("--max-concurrency", type=int, default=128)
    parser.add_argument("--memory-budget-gib", type=float, default=8.0)
    parser.add_argument("--download-retries", type=int, default=4)
    parser.add_argument("--upload-retries", type=int, default=4)
    parser.add_argument("--ramp-interval-seconds", type=float, default=60.0)
    parser.add_argument("--summary-json", type=Path)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--confirm-write", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    if args.max_objects < 0:
        raise ValueError("max-objects cannot be negative")
    credentials = load_r2_credentials(
        args.env_file,
        expected_bucket=args.expected_bucket,
    )
    identity = manifest_identity(args.manifest)
    selected_objects = (
        min(identity["rows"], args.max_objects)
        if args.max_objects
        else identity["rows"]
    )
    first_batch = next(
        iter_manifest_batches(args.manifest, batch_size=1, max_objects=1),
        [],
    )
    if not first_batch:
        raise ValueError("manifest is empty")
    plan = {
        "run_id": args.run_id,
        "manifest": identity,
        "planned_objects": selected_objects,
        "manifest_objects": identity["rows"],
        "source_base_url": args.source_base_url.rstrip("/") + "/",
        "destination_bucket": credentials.bucket,
        "destination_endpoint_configured": bool(credentials.endpoint),
        "sample_source_url": first_batch[0].source_url(args.source_base_url),
        "sample_destination_key": first_batch[0].destination_key,
        "start_concurrency": args.start_concurrency,
        "max_concurrency": args.max_concurrency,
        "memory_budget_gib": args.memory_budget_gib,
        "dry_run": bool(args.dry_run),
    }
    print(json.dumps(plan, ensure_ascii=False, indent=2), flush=True)
    if args.dry_run:
        return 0

    missing_confirmations = [
        name
        for name, value in (
            ("--expected-run-id", args.expected_run_id),
            ("--expected-manifest-sha256", args.expected_manifest_sha256),
            ("--expected-manifest-rows", args.expected_manifest_rows),
            ("--expected-source-base-url", args.expected_source_base_url),
        )
        if value in (None, "")
    ]
    if missing_confirmations:
        parser.error(
            "production upload missing independent confirmations: "
            + ", ".join(missing_confirmations)
        )
    validate_production_contract(
        identity=identity,
        actual_run_id=args.run_id,
        actual_source_base_url=plan["source_base_url"],
        actual_bucket=credentials.bucket,
        expected_run_id=str(args.expected_run_id),
        expected_manifest_sha256=str(args.expected_manifest_sha256),
        expected_manifest_rows=int(args.expected_manifest_rows),
        expected_source_base_url=str(args.expected_source_base_url),
        expected_bucket=args.expected_bucket,
        confirm_write=bool(args.confirm_write),
    )

    r2_client = create_r2_client(
        credentials,
        max_pool_connections=max(args.max_concurrency + 16, 32),
    )
    state_store = CloneStateStore(args.state_db)
    run_started = False
    summary = RunSummary(planned=selected_objects)
    try:
        state_store.start_run(
            run_id=args.run_id,
            manifest_path=identity["path"],
            manifest_sha256=identity["sha256"],
            planned_objects=identity["rows"],
            source_base_url=plan["source_base_url"],
            destination_bucket=credentials.bucket,
            destination_endpoint=credentials.endpoint,
            destination_id=build_destination_id(
                credentials.endpoint,
                credentials.account_id,
                credentials.bucket,
            ),
        )
        run_started = True
        preflight = preflight_destination(
            r2_client,
            credentials=credentials,
            expected_bucket=args.expected_bucket,
            known_completed_keys=lambda key: bool(
                state_store.completed_keys(
                    [key],
                    destination_id=build_destination_id(
                        credentials.endpoint,
                        credentials.account_id,
                        credentials.bucket,
                    ),
                )
            ),
        )
        logging.info(
            "目标预检通过: bucket=%s endpoint_configured=%s existing_cut_key=%s existing_is_known=%s",
            preflight["bucket"],
            bool(preflight["endpoint"]),
            preflight["existing_cut_key"],
            preflight["existing_is_known"],
        )
        sample_presigned = r2_client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": credentials.bucket,
                "Key": first_batch[0].destination_key,
            },
            ExpiresIn=3600,
        )
        r2_base_url, sample_r2_url = build_r2_urls(
            sample_presigned,
            first_batch[0].destination_key,
        )
        state_store.set_run_r2_base_url(args.run_id, r2_base_url)
        logging.info(
            "目标 URL 合约: r2_base_url=%s sample_r2_url=%s",
            r2_base_url,
            sample_r2_url,
        )
        config = CloneConfig(
            source_base_url=plan["source_base_url"],
            destination_bucket=credentials.bucket,
            run_id=args.run_id,
            destination_id=build_destination_id(
                credentials.endpoint,
                credentials.account_id,
                credentials.bucket,
            ),
            r2_base_url=r2_base_url,
            download_retries=args.download_retries,
            upload_retries=args.upload_retries,
        )
        summary = run_clone(
            manifest_path=args.manifest,
            state_store=state_store,
            config=config,
            r2_client=r2_client,
            memory_budget=MemoryBudget(int(args.memory_budget_gib * 1024**3)),
            start_concurrency=args.start_concurrency,
            max_concurrency=args.max_concurrency,
            manifest_batch_size=args.manifest_batch_size,
            max_objects=args.max_objects,
            ramp_interval_seconds=args.ramp_interval_seconds,
        )
        run_status = (
            "completed_with_failures"
            if summary.failed
            else ("partial" if selected_objects < identity["rows"] else "complete")
        )
        state_store.finish_run(args.run_id, summary, status=run_status)
        summary_payload = asdict(summary)
        summary_payload.update(
            {
                "run_id": args.run_id,
                "destination_bucket": credentials.bucket,
                "manifest_sha256": identity["sha256"],
                "r2_base_url": r2_base_url,
                "status": run_status,
                "completed_at": utc_now(),
            }
        )
        if args.summary_json:
            args.summary_json.parent.mkdir(parents=True, exist_ok=True)
            temp_path = args.summary_json.with_suffix(args.summary_json.suffix + ".tmp")
            temp_path.write_text(
                json.dumps(summary_payload, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            temp_path.replace(args.summary_json)
        print(json.dumps(summary_payload, ensure_ascii=False, indent=2), flush=True)
        return 2 if summary.failed else 0
    except Exception as exc:
        if run_started:
            summary = state_store.get_run_summary(
                args.run_id,
                planned=selected_objects,
            )
            state_store.finish_run(
                args.run_id,
                summary,
                status="failed",
                error=str(exc)[:2000],
            )
            if args.summary_json:
                failed_payload = asdict(summary)
                failed_payload.update(
                    {
                        "run_id": args.run_id,
                        "destination_bucket": credentials.bucket,
                        "manifest_sha256": identity["sha256"],
                        "status": "failed",
                        "completed_at": utc_now(),
                        "error": str(exc)[:2000],
                    }
                )
                args.summary_json.parent.mkdir(parents=True, exist_ok=True)
                temp_path = args.summary_json.with_suffix(
                    args.summary_json.suffix + ".tmp"
                )
                temp_path.write_text(
                    json.dumps(failed_payload, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )
                temp_path.replace(args.summary_json)
        raise
    finally:
        state_store.close()


if __name__ == "__main__":
    raise SystemExit(main())
