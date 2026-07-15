import csv
import io
import json
import sys
from concurrent.futures import Future

import pandas as pd
import pytest
from PIL import Image

from post_crop_pipeline import (
    R2UploadClient,
    allocate_per_post_inflight,
    build_r2_key,
    build_destination_id,
    crop_encode_worker,
    load_detection_samples,
    load_download_counts,
    load_uploaded_state,
    make_state_token,
    iter_bounded_futures,
    parse_args,
    read_oriented_image_size,
    validate_destination_confirmation,
    validate_endpoint_confirmation,
    validate_r2_prefix,
)


def _write_jsonl(path, records) -> None:
    path.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )


def test_uploaded_state_is_scoped_to_endpoint_bucket_and_full_key(tmp_path) -> None:
    state_file = tmp_path / "state.jsonl"
    destination_a = build_destination_id("https://account-a.r2.example", "bucket-a")
    destination_b = build_destination_id("https://account-a.r2.example", "bucket-b")
    key = "cut/123/0.webp"
    _write_jsonl(
        state_file,
        [
            {
                "post_id": "123",
                "image_index": 0,
                "upload_key": key,
                "destination_id": destination_a,
            }
        ],
    )

    state_a = load_uploaded_state(str(state_file), destination_a)
    state_b = load_uploaded_state(str(state_file), destination_b)

    assert make_state_token(destination_a, key) in state_a
    assert make_state_token(destination_b, key) not in state_b
    assert make_state_token(destination_a, "other/123/0.webp") not in state_a


def test_state_token_is_compact_for_multi_million_item_sets() -> None:
    destination_a = build_destination_id("https://account-a.r2.example", "bucket-a")
    destination_b = build_destination_id("https://account-a.r2.example", "bucket-b")

    token_a = make_state_token(destination_a, "cut/123/0.webp")
    token_b = make_state_token(destination_b, "cut/123/0.webp")

    assert isinstance(token_a, bytes)
    assert len(token_a) == 16
    assert token_a != token_b


def test_legacy_state_without_destination_is_not_reused(tmp_path, caplog) -> None:
    state_file = tmp_path / "legacy.jsonl"
    destination = build_destination_id("https://account-a.r2.example", "bucket-a")
    _write_jsonl(
        state_file,
        [
            {
                "post_id": "123",
                "image_index": 0,
                "upload_key": "cut/123/0.webp",
            }
        ],
    )

    state = load_uploaded_state(str(state_file), destination)

    assert state == set()
    assert "旧版" in caplog.text


def test_legacy_state_can_be_explicitly_adopted_for_confirmed_target(tmp_path) -> None:
    state_file = tmp_path / "legacy.jsonl"
    destination = build_destination_id("https://account-a.r2.example", "bucket-a")
    _write_jsonl(
        state_file,
        [
            {
                "post_id": "123",
                "image_index": 0,
                "upload_key": "cut/123/0.webp",
            },
            {
                "post_id": "456",
                "image_index": 0,
                "upload_key": "other/456/0.webp",
            },
        ],
    )

    state = load_uploaded_state(
        str(state_file),
        destination,
        adopt_legacy=True,
        expected_prefix="cut",
    )

    assert make_state_token(destination, "cut/123/0.webp") in state
    assert make_state_token(destination, "other/456/0.webp") not in state


def test_r2_key_contract_is_exact() -> None:
    assert build_r2_key("cut", "123_abc", 7) == "cut/123_abc/7.webp"
    assert build_r2_key("datasets/cut", "123", 0) == "datasets/cut/123/0.webp"


@pytest.mark.parametrize(
    "prefix",
    ["", "/cut", "cut/", "cut//nested", r"cut\nested", "cut/../raw", "cut/./raw"],
)
def test_r2_prefix_rejects_ambiguous_or_unsafe_paths(prefix) -> None:
    with pytest.raises(ValueError):
        validate_r2_prefix(prefix)


@pytest.mark.parametrize("post_id", ["", "../123", "123/0", r"123\0", "."])
def test_r2_key_rejects_post_ids_that_can_change_path_shape(post_id) -> None:
    with pytest.raises(ValueError):
        build_r2_key("cut", post_id, 0)


def test_destination_confirmation_rejects_wrong_bucket_or_prefix() -> None:
    validate_destination_confirmation("target", "cut", "target", "cut")

    with pytest.raises(ValueError, match="bucket"):
        validate_destination_confirmation("wrong", "cut", "target", "cut")
    with pytest.raises(ValueError, match="prefix"):
        validate_destination_confirmation("target", "other", "target", "cut")


def test_endpoint_confirmation_rejects_wrong_r2_account() -> None:
    validate_endpoint_confirmation(
        "https://account-a.r2.cloudflarestorage.com/",
        "https://account-a.r2.cloudflarestorage.com",
    )

    with pytest.raises(ValueError, match="endpoint"):
        validate_endpoint_confirmation(
            "https://account-b.r2.cloudflarestorage.com",
            "https://account-a.r2.cloudflarestorage.com",
        )


def test_no_crop_branch_still_outputs_real_webp_bytes() -> None:
    source = io.BytesIO()
    Image.new("RGB", (40, 20), "red").save(source, format="JPEG")

    result = crop_encode_worker(
        {
            "image_bytes": source.getvalue(),
            "plan_applied": False,
            "crop_rect_norm": None,
            "webp_quality": 90,
            "webp_method": 6,
        }
    )

    assert result["ok"] is True
    assert result["applied"] is False
    with Image.open(io.BytesIO(result["payload"])) as output:
        assert output.format == "WEBP"
        assert output.size == (40, 20)


def test_no_crop_webp_fast_path_preserves_original_bytes() -> None:
    source = io.BytesIO()
    Image.new("RGB", (40, 20), "green").save(source, format="WEBP", quality=82)
    payload = source.getvalue()

    result = crop_encode_worker(
        {
            "image_bytes": payload,
            "plan_applied": False,
            "crop_rect_norm": None,
            "webp_quality": 90,
            "webp_method": 6,
        }
    )

    assert result["ok"] is True
    assert result["applied"] is False
    assert result["payload"] == payload


def test_exif_orientation_is_applied_to_planning_and_output() -> None:
    source = io.BytesIO()
    exif = Image.Exif()
    exif[274] = 6
    Image.new("RGB", (40, 20), "blue").save(source, format="JPEG", exif=exif)
    payload = source.getvalue()

    assert read_oriented_image_size(payload) == (20, 40)

    result = crop_encode_worker(
        {
            "image_bytes": payload,
            "plan_applied": False,
            "crop_rect_norm": None,
        }
    )
    with Image.open(io.BytesIO(result["payload"])) as output:
        assert output.size == (20, 40)


def _write_detection_csv(path, rows) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=["custom_id", "has_watermark", "bboxes"]
        )
        writer.writeheader()
        writer.writerows(rows)


def test_identical_duplicate_detection_rows_are_deduplicated(tmp_path) -> None:
    path = tmp_path / "detections.csv"
    row = {
        "custom_id": "123_0",
        "has_watermark": "true",
        "bboxes": "[[0.9, 0.2, 0.98, 0.8]]",
    }
    _write_detection_csv(path, [row, row])

    loaded = load_detection_samples(str(path))

    assert list(loaded) == ["123"]
    assert list(loaded["123"]) == [0]


def test_conflicting_duplicate_detection_rows_fail_closed(tmp_path) -> None:
    path = tmp_path / "detections.csv"
    _write_detection_csv(
        path,
        [
            {
                "custom_id": "123_0",
                "has_watermark": "true",
                "bboxes": "[[0.9, 0.2, 0.98, 0.8]]",
            },
            {
                "custom_id": "123_0",
                "has_watermark": "false",
                "bboxes": "[]",
            },
        ],
    )

    with pytest.raises(ValueError, match="冲突"):
        load_detection_samples(str(path))


def test_identical_duplicate_download_counts_are_deduplicated(tmp_path) -> None:
    frame = pd.DataFrame({"post_id": ["123", "123"], "downloaded_count": [2, 2]})
    path = tmp_path / "metadata.parquet"
    frame.to_parquet(path)

    assert load_download_counts(str(path)) == {"123": 2}


def test_conflicting_duplicate_download_counts_fail_closed(tmp_path) -> None:
    frame = pd.DataFrame({"post_id": ["123", "123"], "downloaded_count": [2, 3]})
    path = tmp_path / "metadata.parquet"
    frame.to_parquet(path)

    with pytest.raises(ValueError, match="冲突"):
        load_download_counts(str(path))


def test_metadata_loader_reads_only_identity_and_count_columns(
    tmp_path, monkeypatch
) -> None:
    frame = pd.DataFrame(
        {
            "post_id": ["123"],
            "downloaded_count": [2],
            "unused_payload": ["x" * 1000],
        }
    )
    path = tmp_path / "metadata.parquet"
    frame.to_parquet(path)
    original_read_parquet = pd.read_parquet
    seen_columns = None

    def recording_read_parquet(*args, **kwargs):
        nonlocal seen_columns
        seen_columns = kwargs.get("columns")
        return original_read_parquet(*args, **kwargs)

    monkeypatch.setattr("post_crop_pipeline.pd.read_parquet", recording_read_parquet)

    assert load_download_counts(str(path)) == {"123": 2}
    assert seen_columns == ["post_id", "downloaded_count"]


def _set_required_cli_env(monkeypatch) -> None:
    values = {
        "POST_CROP_CSV_PATH": "detections.csv",
        "POST_CROP_METADATA_PARQUET": "metadata.parquet",
        "POST_CROP_DOWNLOAD_URL_TEMPLATE": "https://example.test/{post_id}/{image_index}.webp",
        "POST_CROP_UPLOAD_KEY_PREFIX": "cut",
        "R2_ACCOUNT_ID": "account",
        "R2_ACCESS_KEY_ID": "access",
        "R2_SECRET_ACCESS_KEY": "secret",
        "R2_BUCKET": "target",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("POST_CROP_EXPECTED_R2_BUCKET", raising=False)
    monkeypatch.delenv("POST_CROP_EXPECTED_R2_PREFIX", raising=False)
    monkeypatch.setattr("post_crop_pipeline.load_env_file", lambda: None)
    monkeypatch.setattr(sys, "argv", ["post_crop_pipeline.py"])


def test_non_dry_run_cli_requires_independent_destination_confirmation(
    monkeypatch, capsys
) -> None:
    _set_required_cli_env(monkeypatch)

    with pytest.raises(SystemExit):
        parse_args()

    assert "POST_CROP_EXPECTED_R2_BUCKET" in capsys.readouterr().err


def test_non_dry_run_cli_accepts_exact_destination_confirmation(monkeypatch) -> None:
    _set_required_cli_env(monkeypatch)
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_BUCKET", "target")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_PREFIX", "cut")
    monkeypatch.setenv(
        "POST_CROP_EXPECTED_R2_ENDPOINT",
        "https://account.r2.cloudflarestorage.com",
    )

    args = parse_args()

    assert args.expected_r2_bucket == "target"
    assert args.expected_r2_prefix == "cut"
    assert args.expected_r2_endpoint == "https://account.r2.cloudflarestorage.com"
    assert args.r2_prefix == "cut"
    assert args.policy_preset == "cut_700w"


def test_force_and_legacy_state_adoption_are_mutually_exclusive(monkeypatch) -> None:
    _set_required_cli_env(monkeypatch)
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_BUCKET", "target")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_PREFIX", "cut")
    monkeypatch.setenv(
        "POST_CROP_EXPECTED_R2_ENDPOINT",
        "https://account.r2.cloudflarestorage.com",
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["post_crop_pipeline.py", "--force", "--adopt-legacy-state"],
    )

    with pytest.raises(SystemExit):
        parse_args()


def test_upload_call_uses_confirmed_bucket_key_and_webp_content_type() -> None:
    class FakeS3:
        def __init__(self):
            self.calls = []

        def put_object(self, **kwargs):
            self.calls.append(kwargs)
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    fake = FakeS3()
    uploader = R2UploadClient(
        dry_run=True,
        r2_prefix="cut",
        max_pool_connections=1,
        retry_base=0.0,
    )
    uploader.dry_run = False
    uploader._uploader = {"client": fake, "bucket": "target"}

    success, key, error = uploader.upload(  # type: ignore[assignment]
        "123", 0, b"webp-bytes", retries=0
    )

    assert (success, key, error) == (True, "cut/123/0.webp", None)
    assert fake.calls == [
        {
            "Bucket": "target",
            "Key": "cut/123/0.webp",
            "Body": b"webp-bytes",
            "ContentType": "image/webp",
        }
    ]


def test_global_inflight_limit_is_not_multiplied_by_post_workers() -> None:
    assert allocate_per_post_inflight(global_limit=4096, post_workers=12) == 341
    assert allocate_per_post_inflight(global_limit=672, post_workers=12) == 56
    assert allocate_per_post_inflight(global_limit=4, post_workers=12) == 1


def test_post_future_submission_is_bounded(monkeypatch) -> None:
    max_pending_seen = 0

    class FakeExecutor:
        def submit(self, function, item):
            future = Future()
            future.set_result(function(item))
            return future

    def fake_wait(futures, return_when):
        nonlocal max_pending_seen
        pending = set(futures)
        max_pending_seen = max(max_pending_seen, len(pending))
        completed = next(iter(pending))
        pending.remove(completed)
        return {completed}, pending

    monkeypatch.setattr("post_crop_pipeline.wait", fake_wait)
    executor = FakeExecutor()

    results = [
        future.result()
        for future in iter_bounded_futures(
            executor,
            lambda value: value * 2,
            range(20),
            max_inflight=3,
        )
    ]

    assert sorted(results) == [value * 2 for value in range(20)]
    assert max_pending_seen == 3
