import hashlib
import random
import sqlite3
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from r2_clone_finalize import (
    audit_r2_listing,
    export_final_manifest,
    state_snapshot,
    validate_destination_identity,
    verify_r2_samples,
)
from r2_clone_pipeline import (
    CloneResult,
    CloneStateStore,
    R2Credentials,
    RunSummary,
)


WEBP_BYTES = b"RIFF\x14\x00\x00\x00WEBPVP8 " + b"x" * 12
RUN_ID = "finalize-test"
DESTINATION_ID = "destination-a"
BUCKET = "pornpics-cropped-v1"


def make_result(key: str, *, status: str = "verified", mismatch: bool = False):
    post_id, image_name = key.split("/")[1:]
    image_index = int(image_name.removesuffix(".webp"))
    sha256 = hashlib.sha256(WEBP_BYTES).hexdigest()
    return CloneResult(
        run_id=RUN_ID,
        post_id=post_id,
        image_index=image_index,
        image_name=image_name,
        source_key=key,
        source_url="https://pornstar-data.mikolab.bid/" + key,
        destination_bucket=BUCKET,
        destination_key=key,
        r2_base_url="https://r2.example/bucket/",
        r2_url="https://r2.example/bucket/" + key,
        r2_sha256=sha256,
        content_md5="md5",
        expected_bytes=len(WEBP_BYTES) - int(mismatch),
        downloaded_bytes=len(WEBP_BYTES),
        uploaded_bytes=0 if status == "skipped_existing" else len(WEBP_BYTES),
        status=status,
        etag='"etag"',
        version_id=None,
        get_attempts=1,
        put_attempts=1,
        head_attempts=1,
        started_at="start",
        completed_at="done",
        error=None,
        destination_id=DESTINATION_ID,
        source_size_mismatch=mismatch,
    )


def create_complete_state(path: Path) -> None:
    store = CloneStateStore(path)
    store.start_run(
        run_id=RUN_ID,
        manifest_path="manifest.parquet",
        manifest_sha256="a" * 64,
        planned_objects=2,
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket=BUCKET,
        destination_endpoint="https://account.r2.cloudflarestorage.com",
        destination_id=DESTINATION_ID,
    )
    store.record_results(
        [
            make_result("cut/1/0.webp", mismatch=True),
            make_result("cut/2/1.webp", status="skipped_existing"),
        ]
    )
    store.finish_run(
        RUN_ID,
        RunSummary(planned=2, submitted=2, verified=2),
        status="complete",
    )
    store.close()


def test_state_snapshot_and_final_manifest_export(tmp_path: Path) -> None:
    state_path = tmp_path / "state.sqlite"
    create_complete_state(state_path)
    connection = sqlite3.connect(state_path)
    connection.row_factory = sqlite3.Row

    snapshot = state_snapshot(
        connection,
        run_id=RUN_ID,
        expected_rows=2,
        expected_bucket=BUCKET,
    )
    export_path = tmp_path / "final.parquet"
    exported = export_final_manifest(
        connection,
        destination_id=DESTINATION_ID,
        output_path=export_path,
        batch_size=1,
    )
    connection.close()

    assert snapshot["object_count"] == 2
    assert snapshot["status_counts"] == {"skipped_existing": 1, "verified": 1}
    assert snapshot["source_size_mismatch_count"] == 1
    assert snapshot["downloaded_bytes_total"] == len(WEBP_BYTES) * 2
    assert exported["rows"] == 2
    assert len(exported["sha256"]) == 64
    table = pq.read_table(export_path)
    assert table.num_rows == 2
    assert table.column_names == list(exported["columns"])


def test_state_snapshot_rejects_failed_or_incomplete_state(tmp_path: Path) -> None:
    state_path = tmp_path / "state.sqlite"
    store = CloneStateStore(state_path)
    store.start_run(
        run_id=RUN_ID,
        manifest_path="manifest.parquet",
        manifest_sha256="a" * 64,
        planned_objects=2,
        source_base_url="https://pornstar-data.mikolab.bid/",
        destination_bucket=BUCKET,
        destination_endpoint="https://account.r2.cloudflarestorage.com",
        destination_id=DESTINATION_ID,
    )
    failed = make_result("cut/1/0.webp")
    failed.status = "failed"
    failed.error = "boom"
    store.record_result(failed)
    store.finish_run(
        RUN_ID,
        RunSummary(planned=2, submitted=1, failed=1),
        status="completed_with_failures",
    )
    store.close()
    connection = sqlite3.connect(state_path)
    connection.row_factory = sqlite3.Row

    with pytest.raises(ValueError, match="not complete"):
        state_snapshot(
            connection,
            run_id=RUN_ID,
            expected_rows=2,
            expected_bucket=BUCKET,
        )
    connection.close()


class FakeBody:
    def __init__(self, payload: bytes):
        self.payload = payload

    def read(self):
        return self.payload

    def close(self):
        return None


class FakeR2:
    def __init__(self, keys):
        self.keys = keys

    def list_objects_v2(self, **kwargs):
        token = kwargs.get("ContinuationToken")
        if token is None:
            selected = self.keys[:1]
            return {
                "Contents": [
                    {"Key": key, "Size": len(WEBP_BYTES)} for key in selected
                ],
                "IsTruncated": True,
                "NextContinuationToken": "page-2",
            }
        assert token == "page-2"
        return {
            "Contents": [
                {"Key": key, "Size": len(WEBP_BYTES)} for key in self.keys[1:]
            ],
            "IsTruncated": False,
        }

    def get_object(self, **kwargs):
        assert kwargs["Key"] in self.keys
        return {
            "Body": FakeBody(WEBP_BYTES),
            "ContentLength": len(WEBP_BYTES),
            "Metadata": {"sha256": hashlib.sha256(WEBP_BYTES).hexdigest()},
        }


def test_r2_listing_and_authenticated_sample_verification(tmp_path: Path) -> None:
    state_path = tmp_path / "state.sqlite"
    create_complete_state(state_path)
    connection = sqlite3.connect(state_path)
    connection.row_factory = sqlite3.Row
    keys = ["cut/1/0.webp", "cut/2/1.webp"]
    client = FakeR2(keys)

    listing = audit_r2_listing(
        client,
        connection,
        bucket=BUCKET,
        destination_id=DESTINATION_ID,
        expected_count=2,
        expected_bytes=len(WEBP_BYTES) * 2,
        sample_size=2,
        rng=random.Random(7),
    )
    samples = verify_r2_samples(
        client,
        connection,
        bucket=BUCKET,
        destination_id=DESTINATION_ID,
        keys=listing["sample_keys"],
    )
    connection.close()

    assert listing["object_count"] == 2
    assert listing["total_bytes"] == len(WEBP_BYTES) * 2
    assert listing["invalid_key_count"] == 0
    assert len(samples) == 2
    assert all(sample["sha256_matches"] for sample in samples)
    assert all(sample["webp_magic"] for sample in samples)


def test_r2_listing_rejects_same_count_and_bytes_with_substituted_key(
    tmp_path: Path,
) -> None:
    state_path = tmp_path / "state.sqlite"
    create_complete_state(state_path)
    connection = sqlite3.connect(state_path)
    connection.row_factory = sqlite3.Row
    client = FakeR2(["cut/1/0.webp", "cut/3/1.webp"])

    with pytest.raises(ValueError, match="inventory"):
        audit_r2_listing(
            client,
            connection,
            bucket=BUCKET,
            destination_id=DESTINATION_ID,
            expected_count=2,
            expected_bytes=len(WEBP_BYTES) * 2,
            sample_size=2,
            rng=random.Random(7),
        )
    connection.close()


def test_destination_identity_binds_endpoint_account_and_bucket() -> None:
    snapshot = {
        "run": {
            "destination_id": "expected-id",
            "destination_endpoint": "https://account.r2.cloudflarestorage.com",
            "destination_bucket": BUCKET,
        }
    }
    credentials = R2Credentials(
        account_id="different-account",
        access_key_id="access",
        secret_access_key="secret",
        bucket=BUCKET,
        endpoint="https://different-account.r2.cloudflarestorage.com",
    )

    with pytest.raises(ValueError, match="identity"):
        validate_destination_identity(snapshot, credentials)


class RetryAndDuplicateTokenR2(FakeR2):
    def __init__(self):
        super().__init__(["cut/1/0.webp", "cut/2/1.webp"])
        self.calls = 0

    def list_objects_v2(self, **kwargs):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("temporary list failure")
        if kwargs.get("ContinuationToken") is None:
            return {
                "Contents": [
                    {"Key": "cut/1/0.webp", "Size": len(WEBP_BYTES)}
                ],
                "IsTruncated": True,
                "NextContinuationToken": "same-token",
            }
        return {
            "Contents": [
                {"Key": "cut/2/1.webp", "Size": len(WEBP_BYTES)}
            ],
            "IsTruncated": True,
            "NextContinuationToken": "same-token",
        }


def test_r2_listing_retries_pages_and_rejects_duplicate_token(tmp_path: Path) -> None:
    state_path = tmp_path / "state.sqlite"
    create_complete_state(state_path)
    connection = sqlite3.connect(state_path)
    connection.row_factory = sqlite3.Row
    client = RetryAndDuplicateTokenR2()
    sleeps = []

    with pytest.raises(ValueError, match="continuation token"):
        audit_r2_listing(
            client,
            connection,
            bucket=BUCKET,
            destination_id=DESTINATION_ID,
            expected_count=2,
            expected_bytes=len(WEBP_BYTES) * 2,
            sample_size=2,
            list_retries=1,
            sleep=sleeps.append,
        )
    connection.close()

    assert client.calls == 3
    assert sleeps == [1.0]


def test_finalize_watcher_locks_before_touching_shared_markers() -> None:
    script = (Path(__file__).parents[1] / "r2_clone_finalize_watch.sh").read_text(
        encoding="utf-8"
    )

    assert "flock -n" in script
    assert script.index("flock -n") < script.index('rm -f "$root/state/final_audit.exit"')
