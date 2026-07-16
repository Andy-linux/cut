import base64
import hashlib
import sqlite3
import threading
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from r2_clone_pipeline import (
    AdaptiveConcurrency,
    AdaptiveLimiter,
    CloneConfig,
    CloneResult,
    CloneStateStore,
    ManifestItem,
    MemoryBudget,
    R2Credentials,
    RunSummary,
    WindowMetrics,
    build_destination_id,
    build_r2_urls,
    clone_object,
    compute_hashes,
    iter_manifest_batches,
    load_r2_credentials,
    main,
    manifest_identity,
    preflight_destination,
    retry_delay,
    run_clone,
    validate_production_contract,
    validate_manifest_item,
)


WEBP_BYTES = b"RIFF" + (20).to_bytes(4, "little") + b"WEBP" + b"VP8 " + b"x" * 12


def test_manifest_item_uses_new_cut_key_without_renaming() -> None:
    item = validate_manifest_item(
        {
            "post_id": "17798226",
            "image_index": 13,
            "image_name": "13.webp",
            "new_r2_key": "cut/17798226/13.webp",
            "bytes": len(WEBP_BYTES),
        }
    )

    assert item.destination_key == "cut/17798226/13.webp"
    assert item.source_url("https://pornstar-data.mikolab.bid/") == (
        "https://pornstar-data.mikolab.bid/cut/17798226/13.webp"
    )


@pytest.mark.parametrize(
    "key",
    [
        "17798226/13.webp",
        "cut/cut/17798226/13.webp",
        "/cut/17798226/13.webp",
        "cut/17798226/not-an-index.webp",
        "cut/../13.webp",
    ],
)
def test_manifest_item_rejects_noncanonical_cut_keys(key: str) -> None:
    with pytest.raises(ValueError, match="cut key"):
        validate_manifest_item(
            {
                "post_id": "17798226",
                "image_index": 13,
                "image_name": "13.webp",
                "new_r2_key": key,
                "bytes": len(WEBP_BYTES),
            }
        )


@pytest.mark.parametrize(
    ("presigned_url", "expected_base", "expected_url"),
    [
        (
            "https://pornpics-cropped-v1.account.r2.cloudflarestorage.com/"
            "cut/17798226/13.webp?X-Amz-Signature=secret",
            "https://pornpics-cropped-v1.account.r2.cloudflarestorage.com/",
            "https://pornpics-cropped-v1.account.r2.cloudflarestorage.com/"
            "cut/17798226/13.webp",
        ),
        (
            "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
            "cut/17798226/13.webp?X-Amz-Signature=secret",
            "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/",
            "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
            "cut/17798226/13.webp",
        ),
    ],
)
def test_r2_urls_are_actual_unsigned_http_urls_not_s3_uris(
    presigned_url: str, expected_base: str, expected_url: str
) -> None:
    base_url, object_url = build_r2_urls(
        presigned_url, "cut/17798226/13.webp"
    )

    assert base_url == expected_base
    assert object_url == expected_url
    assert "X-Amz" not in object_url
    assert not object_url.startswith("s3://")


def test_compute_hashes_returns_sha256_and_content_md5() -> None:
    sha256_hex, content_md5 = compute_hashes(WEBP_BYTES)

    assert sha256_hex == hashlib.sha256(WEBP_BYTES).hexdigest()
    assert content_md5 == base64.b64encode(hashlib.md5(WEBP_BYTES).digest()).decode()


class FakeResponse:
    status_code = 200
    headers = {"Content-Type": "image/webp", "Content-Length": str(len(WEBP_BYTES))}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, chunk_size: int):
        assert chunk_size > 0
        yield WEBP_BYTES[:10]
        yield WEBP_BYTES[10:]


class FakeR2Client:
    def __init__(self):
        self.put_calls = []
        self.head_calls = []

    def generate_presigned_url(self, _operation, Params, ExpiresIn):
        assert Params == {
            "Bucket": "pornpics-cropped-v1",
            "Key": "cut/17798226/13.webp",
        }
        assert ExpiresIn > 0
        return (
            "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
            "cut/17798226/13.webp?X-Amz-Signature=do-not-store"
        )

    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)
        return {"ETag": '"etag-value"', "VersionId": "v1"}

    def head_object(self, **kwargs):
        self.head_calls.append(kwargs)
        if not self.put_calls:
            error = RuntimeError("not found")
            error.response = {"ResponseMetadata": {"HTTPStatusCode": 404}, "Error": {"Code": "NoSuchKey"}}
            raise error
        put = self.put_calls[-1]
        return {
            "ContentLength": len(put["Body"]),
            "ContentType": "image/webp",
            "Metadata": put["Metadata"],
            "ETag": '"etag-value"',
            "VersionId": "v1",
        }


def test_clone_object_streams_in_memory_and_records_r2_urls_and_sha256() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    r2 = FakeR2Client()
    config = CloneConfig(
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        run_id="test-run",
        download_retries=0,
    )

    result = clone_object(
        item,
        config=config,
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    expected_sha256 = hashlib.sha256(WEBP_BYTES).hexdigest()
    assert result.status == "verified"
    assert result.r2_base_url == (
        "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
    )
    assert result.r2_url == (
        "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
        "cut/17798226/13.webp"
    )
    assert result.r2_sha256 == expected_sha256
    assert result.uploaded_bytes == len(WEBP_BYTES)
    assert result.source_size_mismatch is False
    assert r2.put_calls[0]["Body"] == WEBP_BYTES
    assert r2.put_calls[0]["Key"] == item.destination_key
    assert r2.put_calls[0]["IfNoneMatch"] == "*"
    assert r2.put_calls[0]["Metadata"]["sha256"] == expected_sha256
    assert r2.head_calls == [
        {"Bucket": "pornpics-cropped-v1", "Key": item.destination_key},
    ]


@pytest.mark.parametrize("manifest_bytes", [len(WEBP_BYTES) - 1, len(WEBP_BYTES) + 1])
def test_valid_source_size_drift_is_audited_and_uploaded(
    manifest_bytes: int, tmp_path: Path
) -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=manifest_bytes,
    )
    r2 = FakeR2Client()
    config = CloneConfig(
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        run_id="test-run",
        download_retries=0,
    )

    result = clone_object(
        item,
        config=config,
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "verified"
    assert result.expected_bytes == manifest_bytes
    assert result.downloaded_bytes == len(WEBP_BYTES)
    assert result.source_size_mismatch is True
    assert r2.put_calls[0]["ContentLength"] == len(WEBP_BYTES)
    assert r2.put_calls[0]["Metadata"]["manifest-bytes"] == str(manifest_bytes)
    assert r2.put_calls[0]["Metadata"]["source-size-mismatch"] == "true"
    store = CloneStateStore(tmp_path / f"mismatch-{manifest_bytes}.sqlite")
    store.record_result(result)
    row = store.get_object(item.destination_key, destination_id=result.destination_id)
    assert row["source_size_mismatch"] == 1
    store.close()


class FailingPutR2(FakeR2Client):
    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)
        raise RuntimeError("target unavailable")


def test_source_size_drift_is_preserved_when_upload_fails() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES) - 1,
    )

    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
            upload_retries=0,
        ),
        r2_client=FailingPutR2(),
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "failed"
    assert result.source_size_mismatch is True
    assert result.downloaded_bytes == len(WEBP_BYTES)


class TruncatedResponse(FakeResponse):
    headers = {
        "Content-Type": "image/webp",
        "Content-Length": str(len(WEBP_BYTES) + 1),
    }


def test_clone_object_rejects_body_length_different_from_response_header() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES) + 1,
    )
    r2 = FakeR2Client()

    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
        ),
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: TruncatedResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "failed"
    assert "length" in (result.error or "").lower()
    assert r2.put_calls == []


class SizedResponse(FakeResponse):
    def __init__(self, payload: bytes, headers=None):
        self.payload = payload
        self.headers = headers or {
            "Content-Type": "image/webp",
            "Content-Length": str(len(payload)),
        }

    def iter_content(self, chunk_size: int):
        assert chunk_size > 0
        yield self.payload


def test_source_larger_than_single_object_memory_budget_fails_without_waiting() -> None:
    payload = WEBP_BYTES + b"x" * (55 - len(WEBP_BYTES))
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=40,
    )
    result_box = []

    def run() -> None:
        result_box.append(
            clone_object(
                item,
                config=CloneConfig(
                    source_base_url="https://pornstar-data.mikolab.bid/",
                    destination_bucket="pornpics-cropped-v1",
                    run_id="test-run",
                    download_retries=0,
                ),
                r2_client=FakeR2Client(),
                memory_budget=MemoryBudget(100),
                http_get=lambda *_args, **_kwargs: SizedResponse(payload),
                sleep=lambda _seconds: None,
            )
        )

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout=1)

    assert not thread.is_alive(), "memory reservation deadlocked"
    assert result_box[0].status == "failed"
    assert "exceed memory budget" in (result_box[0].error or "")


class BarrierHeaders(dict):
    def __init__(self, payload_length: int, barrier: threading.Barrier):
        super().__init__(
            {
                "Content-Type": "image/webp",
                "Content-Length": str(payload_length),
            }
        )
        self.barrier = barrier

    def get(self, key, default=None):
        if key == "Content-Length":
            self.barrier.wait(timeout=2)
        return super().get(key, default)


def test_two_workers_with_larger_source_sizes_do_not_deadlock() -> None:
    payload = WEBP_BYTES + b"x" * 40
    barrier = threading.Barrier(2)
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    results = []
    budget = MemoryBudget(len(payload) * 2)

    def run() -> None:
        results.append(
            clone_object(
                item,
                config=CloneConfig(
                    source_base_url="https://pornstar-data.mikolab.bid/",
                    destination_bucket="pornpics-cropped-v1",
                    run_id="test-run",
                    download_retries=0,
                ),
                r2_client=FakeR2Client(),
                memory_budget=budget,
                http_get=lambda *_args, **_kwargs: SizedResponse(
                    payload,
                    BarrierHeaders(len(payload), barrier),
                ),
                sleep=lambda _seconds: None,
            )
        )

    threads = [threading.Thread(target=run, daemon=True) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=3)

    assert all(not thread.is_alive() for thread in threads), "workers deadlocked"
    assert [result.status for result in results] == ["verified", "verified"]


def test_state_store_persists_r2_url_sha256_and_resume_status(tmp_path: Path) -> None:
    store = CloneStateStore(tmp_path / "clone.sqlite")
    destination_id = build_destination_id(
        "https://account.r2.cloudflarestorage.com",
        "account",
        "pornpics-cropped-v1",
    )
    store.start_run(
        run_id="test-run",
        manifest_path="manifest.parquet",
        manifest_sha256="a" * 64,
        planned_objects=1,
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        destination_endpoint="https://account.r2.cloudflarestorage.com",
        destination_id=destination_id,
    )
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            destination_id=destination_id,
            download_retries=0,
        ),
        r2_client=FakeR2Client(),
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )
    store.record_result(result)

    row = store.get_object(item.destination_key, destination_id=destination_id)
    assert row["status"] == "verified"
    assert row["r2_base_url"].startswith("https://")
    assert row["r2_url"].endswith(item.destination_key)
    assert row["r2_sha256"] == hashlib.sha256(WEBP_BYTES).hexdigest()
    assert row["source_size_mismatch"] == 0
    assert store.completed_keys(
        [item.destination_key], destination_id=destination_id
    ) == {item.destination_key}
    assert store.completed_keys(
        [item.destination_key],
        destination_id=build_destination_id(
            "https://other-account.r2.cloudflarestorage.com",
            "other-account",
            "pornpics-cropped-v1",
        ),
    ) == set()
    store.close()


def test_state_store_migrates_source_size_mismatch_column(tmp_path: Path) -> None:
    state_path = tmp_path / "old-state.sqlite"
    store = CloneStateStore(state_path)
    store.close()
    connection = sqlite3.connect(state_path)
    connection.execute("ALTER TABLE objects DROP COLUMN source_size_mismatch")
    connection.commit()
    connection.close()

    migrated = CloneStateStore(state_path)
    migrated.close()
    connection = sqlite3.connect(state_path)
    columns = {
        row[1]
        for row in connection.execute("PRAGMA table_info(objects)").fetchall()
    }
    assert "source_size_mismatch" in columns
    connection.close()


def test_adaptive_concurrency_ramps_up_and_backs_off() -> None:
    controller = AdaptiveConcurrency(start=8, maximum=128)

    assert controller.current == 8
    assert controller.evaluate(
        WindowMetrics(completed=5000, failed=10, throttled=0, resets=0, p95_seconds=0.5)
    ) == 16
    assert controller.evaluate(
        WindowMetrics(completed=5000, failed=150, throttled=20, resets=20, p95_seconds=2.0)
    ) == 8


def test_adaptive_concurrency_backs_off_when_latency_degrades_without_errors() -> None:
    controller = AdaptiveConcurrency(start=8, maximum=128)
    assert controller.evaluate(
        WindowMetrics(completed=5000, failed=0, throttled=0, resets=0, p95_seconds=0.5)
    ) == 16

    assert controller.evaluate(
        WindowMetrics(completed=5000, failed=0, throttled=0, resets=0, p95_seconds=1.0)
    ) == 8


def test_adaptive_concurrency_can_ramp_after_timed_window_sample() -> None:
    controller = AdaptiveConcurrency(start=8, maximum=128)

    assert controller.evaluate(
        WindowMetrics(completed=100, failed=0, throttled=0, resets=0, p95_seconds=0.5)
    ) == 16


def test_adaptive_concurrency_can_extend_to_256_after_healthy_windows() -> None:
    controller = AdaptiveConcurrency(start=128, maximum=256)

    observed = [
        controller.evaluate(
            WindowMetrics(
                completed=5000,
                failed=0,
                throttled=0,
                resets=0,
                p95_seconds=3.0,
            )
        )
        for _ in range(4)
    ]

    assert observed == [160, 192, 224, 256]


def test_adaptive_concurrency_can_extend_to_512_after_healthy_windows() -> None:
    controller = AdaptiveConcurrency(start=256, maximum=512)

    observed = [
        controller.evaluate(
            WindowMetrics(
                completed=5000,
                failed=0,
                throttled=0,
                resets=0,
                p95_seconds=3.0,
            )
        )
        for _ in range(4)
    ]

    assert observed == [320, 384, 448, 512]


def test_retry_delay_includes_jitter() -> None:
    assert retry_delay(0.5, 2, 0.2, random_uniform=lambda _a, _b: 0.1) == 2.1


def test_r2_credentials_load_complete_env_without_exposing_secrets(tmp_path: Path) -> None:
    env_path = tmp_path / "target.env"
    env_path.write_text(
        "\n".join(
            [
                "R2_BUCKET=pornpics-cropped-v1",
                "R2_ACCOUNT_ID=account",
                "R2_ACCESS_KEY_ID=access-secret-value",
                "R2_SECRET_ACCESS_KEY=secret-secret-value",
                "R2_ENDPOINT=https://account.r2.cloudflarestorage.com",
            ]
        ),
        encoding="utf-8",
    )

    credentials = load_r2_credentials(
        env_path, expected_bucket="pornpics-cropped-v1"
    )

    assert credentials.bucket == "pornpics-cropped-v1"
    assert credentials.endpoint == "https://account.r2.cloudflarestorage.com"
    assert "access-secret-value" not in repr(credentials)
    assert "secret-secret-value" not in repr(credentials)


def test_r2_credentials_reject_wrong_bucket_before_client_creation(tmp_path: Path) -> None:
    env_path = tmp_path / "target.env"
    env_path.write_text(
        "R2_BUCKET=wrong\nR2_ACCOUNT_ID=a\nR2_ACCESS_KEY_ID=b\n"
        "R2_SECRET_ACCESS_KEY=c\nR2_ENDPOINT=https://a.example\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="bucket"):
        load_r2_credentials(env_path, expected_bucket="pornpics-cropped-v1")


def test_destination_id_binds_endpoint_account_and_bucket() -> None:
    first = build_destination_id(
        "https://account-a.r2.cloudflarestorage.com/",
        "account-a",
        "pornpics-cropped-v1",
    )
    same = build_destination_id(
        "https://account-a.r2.cloudflarestorage.com",
        "account-a",
        "pornpics-cropped-v1",
    )
    other_account = build_destination_id(
        "https://account-b.r2.cloudflarestorage.com",
        "account-b",
        "pornpics-cropped-v1",
    )

    assert first == same
    assert first != other_account
    assert len(first) == 64


def test_manifest_is_streamed_in_bounded_batches_and_honors_max_objects(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "manifest.parquet"
    table = pa.table(
        {
            "post_id": ["1", "2", "3"],
            "image_index": [0, 1, 2],
            "image_name": ["0.webp", "1.webp", "2.webp"],
            "new_r2_key": ["cut/1/0.webp", "cut/2/1.webp", "cut/3/2.webp"],
            "bytes": [10, 20, 30],
        }
    )
    pq.write_table(table, manifest_path)

    batches = list(iter_manifest_batches(manifest_path, batch_size=2, max_objects=3))

    assert [len(batch) for batch in batches] == [2, 1]
    assert [item.destination_key for batch in batches for item in batch] == [
        "cut/1/0.webp",
        "cut/2/1.webp",
        "cut/3/2.webp",
    ]


def test_adaptive_limiter_applies_runtime_limit_changes() -> None:
    limiter = AdaptiveLimiter(8)

    with limiter.slot():
        assert limiter.active == 1
        limiter.set_limit(16)
        assert limiter.limit == 16

    assert limiter.active == 0


class FakePreflightR2:
    def __init__(self, existing_key=None):
        self.existing_key = existing_key
        self.head_bucket_calls = []

    def head_bucket(self, **kwargs):
        self.head_bucket_calls.append(kwargs)
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def list_objects_v2(self, **_kwargs):
        if self.existing_key is None:
            return {"KeyCount": 0, "Contents": []}
        return {"KeyCount": 1, "Contents": [{"Key": self.existing_key}]}


def test_preflight_accepts_empty_confirmed_bucket() -> None:
    client = FakePreflightR2()
    credentials = R2Credentials(
        account_id="account",
        access_key_id="access",
        secret_access_key="secret",
        bucket="pornpics-cropped-v1",
        endpoint="https://account.r2.cloudflarestorage.com",
    )

    result = preflight_destination(
        client,
        credentials=credentials,
        expected_bucket="pornpics-cropped-v1",
        known_completed_keys=set(),
    )

    assert result["existing_cut_key"] is None
    assert client.head_bucket_calls == [{"Bucket": "pornpics-cropped-v1"}]


def test_preflight_reports_unknown_existing_cut_object_for_recovery() -> None:
    key = "cut/1/0.webp"
    client = FakePreflightR2(existing_key=key)
    credentials = R2Credentials(
        account_id="account",
        access_key_id="access",
        secret_access_key="secret",
        bucket="pornpics-cropped-v1",
        endpoint="https://account.r2.cloudflarestorage.com",
    )

    result = preflight_destination(
        client,
        credentials=credentials,
        expected_bucket="pornpics-cropped-v1",
        known_completed_keys=set(),
    )

    assert result["existing_cut_key"] == key
    assert result["existing_is_known"] is False


def test_run_clone_skips_verified_state_and_records_new_results(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.parquet"
    table = pa.table(
        {
            "post_id": ["1", "2", "3"],
            "image_index": [0, 1, 2],
            "image_name": ["0.webp", "1.webp", "2.webp"],
            "new_r2_key": ["cut/1/0.webp", "cut/2/1.webp", "cut/3/2.webp"],
            "bytes": [len(WEBP_BYTES)] * 3,
        }
    )
    pq.write_table(table, manifest_path)
    store = CloneStateStore(tmp_path / "state.sqlite")
    config = CloneConfig(
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        run_id="test-run",
        destination_id="target-destination",
        download_retries=0,
    )
    already_done = ManifestItem("1", 0, "0.webp", "cut/1/0.webp", len(WEBP_BYTES))
    store.record_result(
        CloneResult(
            run_id="test-run",
            post_id="1",
            image_index=0,
            image_name="0.webp",
            source_key="cut/1/0.webp",
            source_url="https://pornstar-data.mikolab.bid/cut/1/0.webp",
            destination_bucket="pornpics-cropped-v1",
            destination_key="cut/1/0.webp",
            r2_base_url="https://r2.example/bucket/",
            r2_url="https://r2.example/bucket/cut/1/0.webp",
            r2_sha256="a" * 64,
            content_md5="md5",
            expected_bytes=len(WEBP_BYTES),
            downloaded_bytes=len(WEBP_BYTES),
            uploaded_bytes=len(WEBP_BYTES),
            status="verified",
            etag="etag",
            version_id=None,
            get_attempts=1,
            put_attempts=1,
            head_attempts=1,
            started_at="start",
            completed_at="done",
            error=None,
            destination_id=config.destination_id,
        )
    )
    called_keys = []

    def fake_clone(item, **_kwargs):
        called_keys.append(item.destination_key)
        return CloneResult(
            run_id="test-run",
            post_id=item.post_id,
            image_index=item.image_index,
            image_name=item.image_name,
            source_key=item.destination_key,
            source_url=item.source_url(config.source_base_url),
            destination_bucket=config.destination_bucket,
            destination_key=item.destination_key,
            r2_base_url="https://r2.example/bucket/",
            r2_url="https://r2.example/bucket/" + item.destination_key,
            r2_sha256="b" * 64,
            content_md5="md5",
            expected_bytes=item.expected_bytes,
            downloaded_bytes=item.expected_bytes,
            uploaded_bytes=item.expected_bytes,
            status="verified",
            etag="etag",
            version_id=None,
            get_attempts=1,
            put_attempts=1,
            head_attempts=1,
            started_at="start",
            completed_at="done",
            error=None,
            destination_id=config.destination_id,
        )

    summary = run_clone(
        manifest_path=manifest_path,
        state_store=store,
        config=config,
        r2_client=object(),
        memory_budget=MemoryBudget(1024),
        start_concurrency=1,
        max_concurrency=2,
        manifest_batch_size=2,
        max_objects=0,
        clone_func=fake_clone,
        ramp_interval_seconds=3600,
    )

    assert summary.planned == 3
    assert summary.skipped_state == 1
    assert summary.submitted == 2
    assert summary.verified == 2
    assert summary.failed == 0
    assert called_keys == ["cut/2/1.webp", "cut/3/2.webp"]
    assert store.completed_keys(
        [already_done.destination_key, *called_keys],
        destination_id=config.destination_id,
    ) == {
        "cut/1/0.webp",
        "cut/2/1.webp",
        "cut/3/2.webp",
    }
    store.close()


def test_manifest_identity_reports_rows_and_sha256(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": ["1"],
                "image_index": [0],
                "image_name": ["0.webp"],
                "new_r2_key": ["cut/1/0.webp"],
                "bytes": [10],
            }
        ),
        manifest_path,
    )

    identity = manifest_identity(manifest_path)

    assert identity["rows"] == 1
    assert identity["sha256"] == hashlib.sha256(manifest_path.read_bytes()).hexdigest()


def test_cli_dry_run_checks_manifest_and_credentials_without_network(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest_path = tmp_path / "manifest.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": ["1"],
                "image_index": [0],
                "image_name": ["0.webp"],
                "new_r2_key": ["cut/1/0.webp"],
                "bytes": [10],
            }
        ),
        manifest_path,
    )
    env_path = tmp_path / "target.env"
    env_path.write_text(
        "R2_BUCKET=pornpics-cropped-v1\nR2_ACCOUNT_ID=a\n"
        "R2_ACCESS_KEY_ID=b\nR2_SECRET_ACCESS_KEY=c\n"
        "R2_ENDPOINT=https://a.r2.cloudflarestorage.com\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "r2_clone_pipeline.create_r2_client",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("dry-run must not create a network client")
        ),
    )

    exit_code = main(
        [
            "--manifest",
            str(manifest_path),
            "--env-file",
            str(env_path),
            "--state-db",
            str(tmp_path / "state.sqlite"),
            "--run-id",
            "test-run",
            "--expected-bucket",
            "pornpics-cropped-v1",
            "--dry-run",
        ]
    )

    output = capsys.readouterr().out
    assert exit_code == 0
    assert '"planned_objects": 1' in output
    assert "pornpics-cropped-v1" in output
    assert not (tmp_path / "state.sqlite").exists()


def test_production_contract_requires_exact_manifest_source_bucket_and_write_gate() -> None:
    identity = {"rows": 6436400, "sha256": "a" * 64}

    validate_production_contract(
        identity=identity,
        actual_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
        actual_source_base_url="https://pornstar-data.mikolab.bid/",
        actual_bucket="pornpics-cropped-v1",
        expected_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
        expected_manifest_sha256="a" * 64,
        expected_manifest_rows=6436400,
        expected_source_base_url="https://pornstar-data.mikolab.bid/",
        expected_bucket="pornpics-cropped-v1",
        confirm_write=True,
    )

    with pytest.raises(ValueError, match="confirm-write"):
        validate_production_contract(
            identity=identity,
            actual_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            actual_source_base_url="https://pornstar-data.mikolab.bid/",
            actual_bucket="pornpics-cropped-v1",
            expected_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            expected_manifest_sha256="a" * 64,
            expected_manifest_rows=6436400,
            expected_source_base_url="https://pornstar-data.mikolab.bid/",
            expected_bucket="pornpics-cropped-v1",
            confirm_write=False,
        )

    with pytest.raises(ValueError, match="manifest sha256"):
        validate_production_contract(
            identity=identity,
            actual_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            actual_source_base_url="https://pornstar-data.mikolab.bid/",
            actual_bucket="pornpics-cropped-v1",
            expected_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            expected_manifest_sha256="b" * 64,
            expected_manifest_rows=6436400,
            expected_source_base_url="https://pornstar-data.mikolab.bid/",
            expected_bucket="pornpics-cropped-v1",
            confirm_write=True,
        )

    with pytest.raises(ValueError, match="source base"):
        validate_production_contract(
            identity=identity,
            actual_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            actual_source_base_url="https://wrong.example/",
            actual_bucket="pornpics-cropped-v1",
            expected_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            expected_manifest_sha256="a" * 64,
            expected_manifest_rows=6436400,
            expected_source_base_url="https://pornstar-data.mikolab.bid/",
            expected_bucket="pornpics-cropped-v1",
            confirm_write=True,
        )

    with pytest.raises(ValueError, match="run ID"):
        validate_production_contract(
            identity=identity,
            actual_run_id="pornostars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            actual_source_base_url="https://pornstar-data.mikolab.bid/",
            actual_bucket="pornpics-cropped-v1",
            expected_run_id="pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1",
            expected_manifest_sha256="a" * 64,
            expected_manifest_rows=6436400,
            expected_source_base_url="https://pornstar-data.mikolab.bid/",
            expected_bucket="pornpics-cropped-v1",
            confirm_write=True,
        )


def test_state_store_rejects_same_run_id_with_different_manifest(tmp_path: Path) -> None:
    store = CloneStateStore(tmp_path / "state.sqlite")
    kwargs = {
        "run_id": "stable-run",
        "manifest_path": "manifest.parquet",
        "manifest_sha256": "a" * 64,
        "planned_objects": 10,
        "source_base_url": "https://pornstar-data.mikolab.bid/",
        "destination_bucket": "pornpics-cropped-v1",
        "destination_endpoint": "https://account.r2.cloudflarestorage.com",
    }
    store.start_run(**kwargs)

    with pytest.raises(ValueError, match="run identity"):
        store.start_run(**{**kwargs, "manifest_sha256": "b" * 64})
    store.close()


def test_run_audit_records_r2_base_concurrency_and_final_totals(tmp_path: Path) -> None:
    store = CloneStateStore(tmp_path / "state.sqlite")
    store.start_run(
        run_id="audit-run",
        manifest_path="manifest.parquet",
        manifest_sha256="a" * 64,
        planned_objects=10,
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        destination_endpoint="https://account.r2.cloudflarestorage.com",
        destination_id="destination-a",
    )
    store.set_run_r2_base_url("audit-run", "https://r2.example/bucket/")
    store.record_concurrency_event(
        run_id="audit-run",
        previous=8,
        current=16,
        metrics=WindowMetrics(5000, 0, 0, 0, 0.5),
    )
    store.finish_run(
        "audit-run",
        RunSummary(planned=10, submitted=9, skipped_state=1, verified=9, failed=0),
        status="complete",
    )

    run = store.get_run("audit-run")
    events = store.get_concurrency_events("audit-run")
    assert run["r2_base_url"] == "https://r2.example/bucket/"
    assert run["status"] == "complete"
    assert run["verified"] == 9
    assert run["skipped_state"] == 1
    assert run["failed"] == 0
    assert run["last_heartbeat"]
    assert run["completed_at"]
    assert len(events) == 1
    assert events[0]["previous_concurrency"] == 8
    assert events[0]["current_concurrency"] == 16
    store.close()


def test_run_progress_snapshot_survives_abnormal_exit(tmp_path: Path) -> None:
    store = CloneStateStore(tmp_path / "state.sqlite")
    store.start_run(
        run_id="interrupted-run",
        manifest_path="manifest.parquet",
        manifest_sha256="a" * 64,
        planned_objects=6_436_400,
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket="pornpics-cropped-v1",
        destination_endpoint="https://account.r2.cloudflarestorage.com",
        destination_id="destination-a",
    )
    progress = RunSummary(
        planned=1000,
        submitted=900,
        skipped_state=100,
        verified=875,
        failed=25,
    )

    store.update_run_progress("interrupted-run", progress)
    snapshot = store.get_run_summary("interrupted-run", planned=1000)

    assert snapshot == progress
    run = store.get_run("interrupted-run")
    assert run["status"] == "running"
    assert run["submitted"] == 900
    assert run["verified"] == 875
    assert run["failed"] == 25
    assert run["last_heartbeat"]
    store.close()


class RetryHeadR2(FakeR2Client):
    def __init__(self):
        super().__init__()
        self.head_attempt_count = 0

    def head_object(self, **kwargs):
        self.head_attempt_count += 1
        if self.head_attempt_count == 1:
            raise RuntimeError("temporary HEAD failure")
        return super().head_object(**kwargs)


def test_clone_object_retries_head_and_preserves_sha256_evidence() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    r2 = RetryHeadR2()
    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
            upload_retries=1,
            retry_base=0,
        ),
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "verified"
    assert result.head_attempts == 2
    assert result.r2_sha256 == hashlib.sha256(WEBP_BYTES).hexdigest()
    assert result.uploaded_bytes == len(WEBP_BYTES)


class ExistingR2(FakeR2Client):
    def __init__(self, *, sha256: str, content_length: int):
        super().__init__()
        self.existing_sha256 = sha256
        self.existing_content_length = content_length

    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)
        error = RuntimeError("precondition failed")
        error.response = {
            "ResponseMetadata": {"HTTPStatusCode": 412},
            "Error": {"Code": "PreconditionFailed"},
        }
        raise error

    def head_object(self, **kwargs):
        self.head_calls.append(kwargs)
        return {
            "ContentLength": self.existing_content_length,
            "ContentType": "image/webp",
            "Metadata": {"sha256": self.existing_sha256},
            "ETag": '"existing-etag"',
        }


def test_existing_matching_object_is_verified_and_skipped_without_overwrite() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    sha256 = hashlib.sha256(WEBP_BYTES).hexdigest()
    r2 = ExistingR2(sha256=sha256, content_length=len(WEBP_BYTES))

    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
        ),
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "skipped_existing"
    assert result.r2_sha256 == sha256
    assert result.uploaded_bytes == 0
    assert len(r2.put_calls) == 1
    assert r2.put_calls[0]["IfNoneMatch"] == "*"


def test_existing_conflicting_object_fails_closed_without_overwrite() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    r2 = ExistingR2(sha256="f" * 64, content_length=len(WEBP_BYTES))

    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
        ),
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "failed"
    assert "conflict" in (result.error or "").lower()
    assert result.r2_sha256 == hashlib.sha256(WEBP_BYTES).hexdigest()
    assert len(r2.put_calls) == 1
    assert r2.put_calls[0]["IfNoneMatch"] == "*"


class ConflictThenSuccessR2(FakeR2Client):
    def __init__(self):
        super().__init__()
        self.put_attempt_count = 0

    def put_object(self, **kwargs):
        self.put_attempt_count += 1
        if self.put_attempt_count == 1:
            error = RuntimeError("conditional request conflict")
            error.response = {
                "ResponseMetadata": {"HTTPStatusCode": 409},
                "Error": {"Code": "ConditionalRequestConflict"},
            }
            raise error
        return super().put_object(**kwargs)


def test_conditional_put_retries_409_without_unconditional_overwrite() -> None:
    item = ManifestItem(
        post_id="17798226",
        image_index=13,
        image_name="13.webp",
        destination_key="cut/17798226/13.webp",
        expected_bytes=len(WEBP_BYTES),
    )
    r2 = ConflictThenSuccessR2()

    result = clone_object(
        item,
        config=CloneConfig(
            source_base_url="https://pornstar-data.mikolab.bid/",
            destination_bucket="pornpics-cropped-v1",
            run_id="test-run",
            download_retries=0,
            upload_retries=1,
            retry_base=0,
        ),
        r2_client=r2,
        memory_budget=MemoryBudget(1024),
        http_get=lambda *_args, **_kwargs: FakeResponse(),
        sleep=lambda _seconds: None,
    )

    assert result.status == "verified"
    assert result.put_attempts == 2
    assert r2.put_calls[0]["IfNoneMatch"] == "*"
