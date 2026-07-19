import csv
import hashlib
import io
import json
import logging
import sys
from concurrent.futures import Future
from types import SimpleNamespace

import pandas as pd
import pytest
from PIL import Image

import post_crop_pipeline as pipeline
from post_crop_pipeline import (
    R2UploadClient,
    DetectionRow,
    ImageRoute,
    JsonlAppendLogger,
    PostImageRoutes,
    allocate_per_post_inflight,
    cap_post_workers_for_global_limits,
    build_r2_key,
    build_run_fingerprint,
    build_destination_id,
    cancel_and_drain_future_maps,
    crop_encode_worker,
    find_missing_route_posts,
    iter_post_image_routes,
    load_completed_output_tokens,
    load_detection_samples,
    load_download_counts,
    load_uploaded_state,
    make_completed_output_token,
    make_process_executor,
    make_state_token,
    missing_required_sample_indices,
    iter_bounded_futures,
    parse_args,
    parse_bboxes,
    parse_bool,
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


def test_jsonl_logger_reuses_one_file_handle(tmp_path, monkeypatch) -> None:
    path = tmp_path / "events.jsonl"
    real_open = open
    target_open_count = 0

    def tracking_open(file, *args, **kwargs):
        nonlocal target_open_count
        if str(file) == str(path):
            target_open_count += 1
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr("builtins.open", tracking_open)
    logger = JsonlAppendLogger(str(path))
    logger.append({"value": 1})
    logger.append({"value": 2})
    logger.close()

    assert target_open_count == 1
    assert [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] == [
        {"value": 1},
        {"value": 2},
    ]


def test_uploaded_state_is_scoped_to_endpoint_bucket_and_full_key(tmp_path) -> None:
    state_file = tmp_path / "state.jsonl"
    destination_a = build_destination_id("https://account-a.r2.example", "bucket-a")
    destination_b = build_destination_id("https://account-a.r2.example", "bucket-b")
    run_a = "run-a"
    run_b = "run-b"
    key = "cut/123/0.webp"
    _write_jsonl(
        state_file,
        [
            {
                "post_id": "123",
                "image_index": 0,
                "upload_key": key,
                "destination_id": destination_a,
                "run_fingerprint": run_a,
            }
        ],
    )

    state_a = load_uploaded_state(str(state_file), destination_a, run_a)
    state_b = load_uploaded_state(str(state_file), destination_b, run_a)
    state_other_run = load_uploaded_state(str(state_file), destination_a, run_b)

    assert make_state_token(destination_a, run_a, key) in state_a
    assert make_state_token(destination_b, run_a, key) not in state_b
    assert make_state_token(destination_a, run_b, key) not in state_other_run
    assert make_state_token(destination_a, run_a, "other/123/0.webp") not in state_a


def test_state_token_is_compact_for_multi_million_item_sets() -> None:
    destination_a = build_destination_id("https://account-a.r2.example", "bucket-a")
    destination_b = build_destination_id("https://account-a.r2.example", "bucket-b")

    token_a = make_state_token(destination_a, "run-a", "cut/123/0.webp")
    token_b = make_state_token(destination_b, "run-a", "cut/123/0.webp")
    token_other_run = make_state_token(destination_a, "run-b", "cut/123/0.webp")

    assert isinstance(token_a, bytes)
    assert len(token_a) == 16
    assert token_a != token_b
    assert token_a != token_other_run


def test_run_fingerprint_changes_with_batch_inputs(tmp_path) -> None:
    csv_path = tmp_path / "detections.csv"
    parquet_path = tmp_path / "metadata.parquet"
    csv_path.write_text("a", encoding="utf-8")
    parquet_path.write_bytes(b"b")

    first = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        str(parquet_path),
        "https://example.test/{post_id}/{image_index}.webp",
        "cut_700w",
    )
    different_run = build_run_fingerprint(
        "batch-b",
        str(csv_path),
        str(parquet_path),
        "https://example.test/{post_id}/{image_index}.webp",
        "cut_700w",
    )
    csv_path.write_text("changed-size", encoding="utf-8")
    different_input = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        str(parquet_path),
        "https://example.test/{post_id}/{image_index}.webp",
        "cut_700w",
    )

    assert len(first) == 64
    assert first != different_run
    assert first != different_input


def test_run_fingerprint_changes_with_explicit_route_manifest(tmp_path) -> None:
    csv_path = tmp_path / "detections.csv"
    route_path = tmp_path / "routes.parquet"
    csv_path.write_text("a", encoding="utf-8")
    route_path.write_bytes(b"routes-a")

    first = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        None,
        None,
        "cut_700w",
        image_routes_parquet=str(route_path),
    )
    route_path.write_bytes(b"routes-changed")
    changed = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        None,
        None,
        "cut_700w",
        image_routes_parquet=str(route_path),
    )

    assert first != changed


def test_run_fingerprint_binds_completed_manifest_identity(tmp_path) -> None:
    csv_path = tmp_path / "detections.csv"
    route_path = tmp_path / "routes.parquet"
    completed_path = tmp_path / "completed.parquet"
    csv_path.write_text("a", encoding="utf-8")
    route_path.write_bytes(b"routes")
    completed_path.write_bytes(b"completed-a")

    first = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        None,
        None,
        "cut_700w",
        image_routes_parquet=str(route_path),
        completed_manifest_parquet=str(completed_path),
        completed_manifest_sha256="1" * 64,
        completed_manifest_rows=2,
    )
    completed_path.write_bytes(b"completed-changed")
    changed_file = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        None,
        None,
        "cut_700w",
        image_routes_parquet=str(route_path),
        completed_manifest_parquet=str(completed_path),
        completed_manifest_sha256="1" * 64,
        completed_manifest_rows=2,
    )
    changed_confirmation = build_run_fingerprint(
        "batch-a",
        str(csv_path),
        None,
        None,
        "cut_700w",
        image_routes_parquet=str(route_path),
        completed_manifest_parquet=str(completed_path),
        completed_manifest_sha256="2" * 64,
        completed_manifest_rows=2,
    )

    assert first != changed_file
    assert changed_file != changed_confirmation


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

    state = load_uploaded_state(str(state_file), destination, "run-a")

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
        "run-a",
        adopt_legacy=True,
        expected_prefix="cut",
    )

    assert make_state_token(destination, "run-a", "cut/123/0.webp") in state
    assert make_state_token(destination, "run-a", "other/456/0.webp") not in state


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
            "webp_method": pipeline.OUTPUT_WEBP_METHOD,
        }
    )

    assert result["ok"] is True
    assert result["applied"] is False
    with Image.open(io.BytesIO(result["payload"])) as output:
        assert output.format == "WEBP"
        assert output.size == (40, 20)


def test_output_webp_method_defaults_to_fastest_mode() -> None:
    assert pipeline.OUTPUT_WEBP_METHOD == 0


def test_crop_worker_uses_global_webp_method_without_task_override(
    monkeypatch,
) -> None:
    source = io.BytesIO()
    Image.new("RGB", (32, 24), "red").save(source, format="JPEG")
    payload = source.getvalue()
    observed_methods = []
    real_save = Image.Image.save

    def tracking_save(image, fp, format=None, **params):
        if format == "WEBP":
            observed_methods.append(params.get("method"))
        return real_save(image, fp, format=format, **params)

    monkeypatch.setattr(Image.Image, "save", tracking_save)

    result = crop_encode_worker(
        {
            "image_bytes": payload,
            "plan_applied": False,
            "crop_rect_norm": None,
        }
    )

    assert result["ok"] is True
    assert observed_methods == [0]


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
            "webp_method": pipeline.OUTPUT_WEBP_METHOD,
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


def _write_image_routes(path, rows) -> None:
    pd.DataFrame(rows).to_parquet(path, index=False)


def _write_completed_manifest(path, rows) -> tuple[str, int]:
    pd.DataFrame(rows).to_parquet(path, index=False)
    return hashlib.sha256(path.read_bytes()).hexdigest(), len(rows)


def _completed_manifest_row(post_id, image_index, *, new_r2_key=None):
    return {
        "post_id": str(post_id),
        "image_index": image_index,
        "new_r2_key": new_r2_key or f"cut/{post_id}/{image_index}.webp",
    }


def test_completed_manifest_loads_compact_exact_key_tokens(tmp_path) -> None:
    path = tmp_path / "completed.parquet"
    sha256, rows = _write_completed_manifest(
        path,
        [
            _completed_manifest_row("20", 2),
            _completed_manifest_row("10", 0),
        ],
    )

    tokens = load_completed_output_tokens(
        str(path),
        expected_prefix="cut",
        expected_sha256=sha256,
        expected_rows=rows,
    )

    assert tokens == {
        make_completed_output_token("cut/10/0.webp"),
        make_completed_output_token("cut/20/2.webp"),
    }
    assert all(isinstance(token, bytes) and len(token) == 16 for token in tokens)


@pytest.mark.parametrize(
    ("rows", "error_match"),
    [
        (
            [
                _completed_manifest_row("10", 0),
                _completed_manifest_row("10", 0),
            ],
            "重复",
        ),
        (
            [_completed_manifest_row("10", -1, new_r2_key="cut/10/-1.webp")],
            "不能为负数",
        ),
        (
            [_completed_manifest_row("10", 0, new_r2_key="cut/other/0.webp")],
            "不匹配",
        ),
    ],
)
def test_completed_manifest_rejects_unsafe_identity_or_key(
    tmp_path, rows, error_match
) -> None:
    path = tmp_path / "completed.parquet"
    sha256, row_count = _write_completed_manifest(path, rows)

    with pytest.raises(ValueError, match=error_match):
        load_completed_output_tokens(
            str(path),
            expected_prefix="cut",
            expected_sha256=sha256,
            expected_rows=row_count,
        )


def test_completed_manifest_requires_exact_sha256_and_rows(tmp_path) -> None:
    path = tmp_path / "completed.parquet"
    sha256, rows = _write_completed_manifest(
        path, [_completed_manifest_row("10", 0)]
    )

    with pytest.raises(ValueError, match="SHA-256"):
        load_completed_output_tokens(
            str(path),
            expected_prefix="cut",
            expected_sha256="0" * 64,
            expected_rows=rows,
        )
    with pytest.raises(ValueError, match="行数"):
        load_completed_output_tokens(
            str(path),
            expected_prefix="cut",
            expected_sha256=sha256,
            expected_rows=rows + 1,
        )


def _image_route_row(
    post_id,
    image_index,
    source_url,
    *,
    source_location="pornstar_primary",
    source_status="http_200",
    source_is_valid=True,
    source_http_status=200,
):
    return {
        "post_id": str(post_id),
        "image_index": image_index,
        "image_name": f"{image_index}.webp",
        "source_url": source_url,
        "source_location": source_location,
        "source_status": source_status,
        "source_is_valid": source_is_valid,
        "source_http_status": source_http_status,
    }


def test_image_routes_stream_by_post_preserves_explicit_indices_and_hosts(
    tmp_path,
) -> None:
    path = tmp_path / "routes.parquet"
    _write_image_routes(
        path,
        [
            _image_route_row(
                "10",
                0,
                "https://pornstar-data.mikolab.bid/10/0.webp",
            ),
            _image_route_row(
                "10",
                2,
                "https://porn-channel-data.mikolab.bid/10/2.webp",
                source_location="porn_channel",
            ),
            _image_route_row(
                "20",
                1,
                "https://pornpics-bondage-bukkake-lesbian-shemale.mikolab.bid/"
                "bondage/20/1.webp",
                source_location="bbls",
            ),
        ],
    )

    posts = list(iter_post_image_routes(str(path)))

    assert posts == [
        PostImageRoutes(
            post_id="10",
            images=(
                ImageRoute(
                    post_id="10",
                    image_index=0,
                    image_name="0.webp",
                    source_url="https://pornstar-data.mikolab.bid/10/0.webp",
                    source_location="pornstar_primary",
                    source_status="http_200",
                    source_is_valid=True,
                    source_http_status=200,
                ),
                ImageRoute(
                    post_id="10",
                    image_index=2,
                    image_name="2.webp",
                    source_url="https://porn-channel-data.mikolab.bid/10/2.webp",
                    source_location="porn_channel",
                    source_status="http_200",
                    source_is_valid=True,
                    source_http_status=200,
                ),
            ),
        ),
        PostImageRoutes(
            post_id="20",
            images=(
                ImageRoute(
                    post_id="20",
                    image_index=1,
                    image_name="1.webp",
                    source_url=(
                        "https://pornpics-bondage-bukkake-lesbian-shemale.mikolab.bid/"
                        "bondage/20/1.webp"
                    ),
                    source_location="bbls",
                    source_status="http_200",
                    source_is_valid=True,
                    source_http_status=200,
                ),
            ),
        ),
    ]


def test_image_routes_keep_missing_url_as_incomplete_post(tmp_path) -> None:
    path = tmp_path / "routes.parquet"
    _write_image_routes(
        path,
        [
            _image_route_row("10", 0, "https://a.example/10/0.webp"),
            _image_route_row(
                "10",
                1,
                None,
                source_status="all_candidates_404",
                source_is_valid=False,
                source_http_status=None,
            ),
        ],
    )

    post = next(iter_post_image_routes(str(path)))

    assert post.is_complete is False
    assert post.missing_indices == (1,)


def test_image_routes_reject_unsorted_or_duplicate_identity(tmp_path) -> None:
    unsorted_path = tmp_path / "unsorted.parquet"
    duplicate_path = tmp_path / "duplicate.parquet"
    _write_image_routes(
        unsorted_path,
        [
            _image_route_row("20", 0, "https://a.example/20/0.webp"),
            _image_route_row("10", 0, "https://a.example/10/0.webp"),
        ],
    )
    _write_image_routes(
        duplicate_path,
        [
            _image_route_row("10", 0, "https://a.example/10/0.webp"),
            _image_route_row("10", 0, "https://a.example/10/0.webp"),
        ],
    )

    with pytest.raises(ValueError, match="排序"):
        list(iter_post_image_routes(str(unsorted_path)))
    with pytest.raises(ValueError, match="重复"):
        list(iter_post_image_routes(str(duplicate_path)))


def test_route_manifest_coverage_finds_detection_posts_without_routes(
    tmp_path,
) -> None:
    path = tmp_path / "routes.parquet"
    _write_image_routes(
        path,
        [
            _image_route_row("10", 0, "https://a.example/10/0.webp"),
            _image_route_row("20", 0, "https://a.example/20/0.webp"),
        ],
    )

    assert find_missing_route_posts(str(path), {"10", "30"}) == {"30"}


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


@pytest.mark.parametrize("value", ["tru", "", None, "unknown"])
def test_unknown_watermark_boolean_fails_closed(value) -> None:
    with pytest.raises(ValueError, match="布尔"):
        parse_bool(value)


@pytest.mark.parametrize("value", ["not-json", "[[NaN, 0, 1, 1]]", "[1, 2]"])
def test_malformed_or_nonfinite_bboxes_fail_closed(value) -> None:
    with pytest.raises(ValueError, match="bbox"):
        parse_bboxes(value)


def test_watermark_true_without_bbox_is_quarantined_per_post(tmp_path) -> None:
    path = tmp_path / "detections.csv"
    _write_detection_csv(
        path,
        [{"custom_id": "123_0", "has_watermark": "true", "bboxes": "[]"}],
    )

    loaded = load_detection_samples(str(path))

    row = loaded["123"][0]
    assert row.valid is False
    assert row.has_watermark is False
    assert row.bboxes == []
    assert "有水印但无有效 bbox" in (row.error or "")


def test_blank_detection_result_is_quarantined_not_treated_as_no_watermark(
    tmp_path,
) -> None:
    path = tmp_path / "detections.csv"
    _write_detection_csv(
        path,
        [{"custom_id": "123_1", "has_watermark": "", "bboxes": ""}],
    )

    row = load_detection_samples(str(path))["123"][1]

    assert row.valid is False
    assert "布尔值" in (row.error or "")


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
        "POST_CROP_RUN_ID": "test-run",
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
    assert args.run_id == "test-run"


def test_cli_accepts_explicit_route_manifest_without_legacy_source(
    monkeypatch,
) -> None:
    _set_required_cli_env(monkeypatch)
    monkeypatch.delenv("POST_CROP_METADATA_PARQUET")
    monkeypatch.delenv("POST_CROP_DOWNLOAD_URL_TEMPLATE")
    monkeypatch.setenv("POST_CROP_IMAGE_ROUTES_PARQUET", "routes.parquet")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_BUCKET", "target")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_PREFIX", "cut")
    monkeypatch.setenv(
        "POST_CROP_EXPECTED_R2_ENDPOINT",
        "https://account.r2.cloudflarestorage.com",
    )

    args = parse_args()

    assert args.image_routes_parquet == "routes.parquet"
    assert args.metadata_parquet is None
    assert args.base_url_template is None


def test_cli_accepts_independently_confirmed_completed_manifest(monkeypatch) -> None:
    _set_required_cli_env(monkeypatch)
    monkeypatch.setenv("POST_CROP_COMPLETED_MANIFEST_PARQUET", "completed.parquet")
    monkeypatch.setenv("POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256", "a" * 64)
    monkeypatch.setenv("POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS", "6436400")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_BUCKET", "target")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_PREFIX", "cut")
    monkeypatch.setenv(
        "POST_CROP_EXPECTED_R2_ENDPOINT",
        "https://account.r2.cloudflarestorage.com",
    )

    args = parse_args()

    assert args.completed_manifest_parquet == "completed.parquet"
    assert args.expected_completed_manifest_sha256 == "a" * 64
    assert args.expected_completed_manifest_rows == 6436400


def test_cli_rejects_partial_completed_manifest_confirmation(
    monkeypatch, capsys
) -> None:
    _set_required_cli_env(monkeypatch)
    monkeypatch.setenv("POST_CROP_COMPLETED_MANIFEST_PARQUET", "completed.parquet")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_BUCKET", "target")
    monkeypatch.setenv("POST_CROP_EXPECTED_R2_PREFIX", "cut")
    monkeypatch.setenv(
        "POST_CROP_EXPECTED_R2_ENDPOINT",
        "https://account.r2.cloudflarestorage.com",
    )

    with pytest.raises(SystemExit):
        parse_args()

    error = capsys.readouterr().err
    assert "POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256" in error
    assert "POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS" in error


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


def test_post_workers_are_capped_by_smallest_global_stage_limit() -> None:
    assert cap_post_workers_for_global_limits(12, 4096, 672, 4096) == 12
    assert cap_post_workers_for_global_limits(12, 4, 2, 8) == 2
    assert cap_post_workers_for_global_limits(12, 0, 0, 0) == 1


def test_process_pool_uses_spawn_context() -> None:
    executor = make_process_executor(1)
    try:
        assert executor._mp_context.get_start_method() == "spawn"
    finally:
        executor.shutdown()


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


def test_cancel_and_drain_future_maps_clears_all_orphan_tasks(monkeypatch) -> None:
    futures = [Future(), Future(), Future()]
    first_map = {futures[0]: 0, futures[1]: 1}
    second_map = {futures[2]: {"image_index": 2}}
    waited = []

    def fake_wait(items, **_kwargs):
        waited.extend(items)
        return set(items), set()

    monkeypatch.setattr(pipeline, "wait", fake_wait)

    cancel_and_drain_future_maps(first_map, second_map)

    assert set(waited) == set(futures)
    assert all(future.cancelled() for future in futures)
    assert first_map == {}
    assert second_map == {}


def test_main_exits_with_pipeline_status(monkeypatch) -> None:
    monkeypatch.setattr(pipeline, "parse_args", lambda: object())
    monkeypatch.setattr(pipeline, "process_posts", lambda _: 2)

    with pytest.raises(SystemExit) as exc_info:
        pipeline.main()

    assert exc_info.value.code == 2


def test_detection_preflight_failure_returns_nonzero(monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "load_detection_samples",
        lambda *_: (_ for _ in ()).throw(ValueError("broken csv")),
    )
    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=True,
        force=False,
        max_posts=0,
        post_id=[],
        csv_path="detections.csv",
        metadata_parquet="metadata.parquet",
        base_url_template="https://example.test/{post_id}/{image_index}.webp",
        download_retries=0,
        upload_retries=0,
    )

    assert pipeline.process_posts(args) == 1


def test_missing_required_sample_is_detected_before_policy_inference() -> None:
    assert missing_required_sample_indices([0, 1], {0: b"sample-0"}) == [1]
    assert missing_required_sample_indices([0], {0: b"sample-0"}) == []


def test_required_sample_failure_aborts_post_without_upload_or_state(
    tmp_path, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    csv_path = tmp_path / "detections.csv"
    metadata_path = tmp_path / "metadata.parquet"
    csv_path.write_text("fixture", encoding="utf-8")
    metadata_path.write_bytes(b"fixture")

    sample_bbox = pipeline.BBoxNorm(0.90, 0.20, 0.98, 0.80)
    detections = {
        "123": {
            0: DetectionRow("123", 0, True, [sample_bbox]),
            1: DetectionRow("123", 1, True, [sample_bbox]),
        }
    }
    monkeypatch.setattr(pipeline, "load_detection_samples", lambda *_: detections)
    monkeypatch.setattr(pipeline, "load_download_counts", lambda *_: {"123": 3})
    monkeypatch.setattr(pipeline, "preflight_exception_cleanup", lambda: None)

    image_buffer = io.BytesIO()
    Image.new("RGB", (32, 32), "red").save(image_buffer, format="WEBP")
    valid_payload = image_buffer.getvalue()

    class FakeDownloadClient:
        def __init__(self, **_):
            pass

        def download(self, url):
            if url.endswith("/1.webp"):
                return None, "simulated sample failure"
            return valid_payload, None

        def close(self):
            pass

    class FakeUploader:
        upload_calls = []

        def __init__(self, dry_run, r2_prefix, **_):
            self.dry_run = dry_run
            self.r2_prefix = r2_prefix
            self.endpoint = "https://account.r2.example"
            self.bucket = "target"
            self.destination_id = "destination"

        def make_key(self, post_id, image_index):
            return build_r2_key(self.r2_prefix, post_id, image_index)

        def upload(self, *args, **kwargs):
            self.upload_calls.append((args, kwargs))
            return True, self.make_key(args[0], args[1]), None

    logger_records = {}

    class FakeLogger:
        def __init__(self, file_path, **_kwargs):
            self.records = logger_records.setdefault(file_path, [])

        def append(self, record):
            self.records.append(record)

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "DownloadClient", FakeDownloadClient)
    monkeypatch.setattr(pipeline, "R2UploadClient", FakeUploader)
    monkeypatch.setattr(pipeline, "JsonlAppendLogger", FakeLogger)

    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=False,
        force=False,
        max_posts=0,
        post_id=[],
        csv_path=str(csv_path),
        metadata_parquet=str(metadata_path),
        base_url_template="https://example.test/{post_id}/{image_index}.webp",
        policy_preset="cut_700w",
        run_id="test-run",
        download_retries=0,
        upload_retries=0,
        success_log="success",
        failed_log="failed",
        crop_log="crop",
        state_file=str(tmp_path / "state.jsonl"),
        r2_prefix="cut",
        r2_max_pool_connections=1,
        upload_retry_base=0.0,
        adopt_legacy_state=False,
        download_workers=2,
        process_workers=1,
        upload_workers=1,
        post_workers=1,
        post_max_inflight=1,
        download_max_inflight=2,
        process_max_inflight=1,
        upload_max_inflight=1,
        http_pool_connections=2,
        download_connect_timeout=1.0,
        download_read_timeout=1.0,
        download_retry_base=0.0,
        http_adapter_retries=0,
    )

    result = pipeline.process_posts(args)

    assert result == 2
    assert FakeUploader.upload_calls == []
    assert logger_records.get("success", []) == []
    assert logger_records.get(str(tmp_path / "state.jsonl"), []) == []
    assert any(record["stage"] == "sample_policy" for record in logger_records["failed"])
    assert "失败=3" in caplog.text


def test_invalid_detection_row_aborts_post_before_download_or_upload(
    tmp_path, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    csv_path = tmp_path / "detections.csv"
    metadata_path = tmp_path / "metadata.parquet"
    csv_path.write_text("fixture", encoding="utf-8")
    metadata_path.write_bytes(b"fixture")

    detections = {
        "123": {
            1: DetectionRow(
                "123",
                1,
                False,
                [],
                valid=False,
                error="无法解析布尔值: ''",
            )
        }
    }
    monkeypatch.setattr(pipeline, "load_detection_samples", lambda *_: detections)
    monkeypatch.setattr(pipeline, "load_download_counts", lambda *_: {"123": 3})
    monkeypatch.setattr(pipeline, "preflight_exception_cleanup", lambda: None)

    class FakeDownloadClient:
        calls = 0

        def __init__(self, **_kwargs):
            pass

        def download(self, _url):
            FakeDownloadClient.calls += 1
            raise AssertionError("隔离 post 不应下载")

        def close(self):
            pass

    class FakeUploader:
        upload_calls = []

        def __init__(self, dry_run, r2_prefix, **_kwargs):
            self.dry_run = dry_run
            self.r2_prefix = r2_prefix
            self.endpoint = "https://account.r2.example"
            self.bucket = "target"
            self.destination_id = "destination"

        def make_key(self, post_id, image_index):
            return build_r2_key(self.r2_prefix, post_id, image_index)

        def upload(self, *args, **kwargs):
            self.upload_calls.append((args, kwargs))
            return True, self.make_key(args[0], args[1]), None

    logger_records = {}

    class FakeLogger:
        def __init__(self, file_path, **_kwargs):
            self.records = logger_records.setdefault(file_path, [])

        def append(self, record):
            self.records.append(record)

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "DownloadClient", FakeDownloadClient)
    monkeypatch.setattr(pipeline, "R2UploadClient", FakeUploader)
    monkeypatch.setattr(pipeline, "JsonlAppendLogger", FakeLogger)

    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=False,
        force=False,
        max_posts=0,
        post_id=[],
        csv_path=str(csv_path),
        metadata_parquet=str(metadata_path),
        base_url_template="https://example.test/{post_id}/{image_index}.webp",
        policy_preset="cut_700w",
        run_id="test-run",
        download_retries=0,
        upload_retries=0,
        success_log="success",
        failed_log="failed",
        crop_log="crop",
        state_file=str(tmp_path / "state.jsonl"),
        r2_prefix="cut",
        r2_max_pool_connections=1,
        upload_retry_base=0.0,
        adopt_legacy_state=False,
        download_workers=1,
        process_workers=1,
        upload_workers=1,
        post_workers=1,
        post_max_inflight=1,
        download_max_inflight=1,
        process_max_inflight=1,
        upload_max_inflight=1,
        http_pool_connections=1,
        download_connect_timeout=1.0,
        download_read_timeout=1.0,
        download_retry_base=0.0,
        http_adapter_retries=0,
    )

    result = pipeline.process_posts(args)

    assert result == 2
    assert FakeDownloadClient.calls == 0
    assert FakeUploader.upload_calls == []
    assert logger_records.get("success", []) == []
    assert logger_records.get(str(tmp_path / "state.jsonl"), []) == []
    assert any(record["stage"] == "detection" for record in logger_records["failed"])
    assert "失败=3" in caplog.text


def test_explicit_route_manifest_downloads_actual_urls_and_preserves_upload_indices(
    tmp_path, monkeypatch
) -> None:
    csv_path = tmp_path / "detections.csv"
    route_path = tmp_path / "routes.parquet"
    csv_path.write_text("fixture", encoding="utf-8")
    _write_image_routes(
        route_path,
        [
            _image_route_row(
                "123",
                0,
                "https://pornstar-data.mikolab.bid/123/0.webp",
            ),
            _image_route_row(
                "123",
                2,
                "https://porn-channel-data.mikolab.bid/123/2.webp",
                source_location="porn_channel",
            ),
            _image_route_row(
                "456",
                0,
                None,
                source_status="all_candidates_404",
                source_is_valid=False,
                source_http_status=None,
            ),
        ],
    )
    detections = {
        "123": {0: DetectionRow("123", 0, False, [])},
        "456": {0: DetectionRow("456", 0, False, [])},
    }
    monkeypatch.setattr(pipeline, "load_detection_samples", lambda *_: detections)
    monkeypatch.setattr(
        pipeline,
        "load_download_counts",
        lambda *_: (_ for _ in ()).throw(AssertionError("不应加载 legacy metadata")),
    )
    monkeypatch.setattr(pipeline, "preflight_exception_cleanup", lambda: None)

    image_buffer = io.BytesIO()
    Image.new("RGB", (32, 32), "red").save(image_buffer, format="WEBP")
    payload = image_buffer.getvalue()

    class FakeDownloadClient:
        urls = []

        def __init__(self, **_kwargs):
            pass

        def download(self, url):
            self.urls.append(url)
            return payload, None

        def close(self):
            pass

    class FakeUploader:
        upload_calls = []

        def __init__(self, dry_run, r2_prefix, **_kwargs):
            self.dry_run = dry_run
            self.r2_prefix = r2_prefix
            self.endpoint = "https://account.r2.example"
            self.bucket = "target"
            self.destination_id = "destination"

        def make_key(self, post_id, image_index):
            return build_r2_key(self.r2_prefix, post_id, image_index)

        def upload(self, post_id, image_index, payload, retries, content_type):
            key = self.make_key(post_id, image_index)
            self.upload_calls.append((post_id, image_index, key))
            return True, key, None

    logger_records = {}

    class FakeLogger:
        def __init__(self, file_path, **_kwargs):
            self.records = logger_records.setdefault(file_path, [])

        def append(self, record):
            self.records.append(record)

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "DownloadClient", FakeDownloadClient)
    monkeypatch.setattr(pipeline, "R2UploadClient", FakeUploader)
    monkeypatch.setattr(pipeline, "JsonlAppendLogger", FakeLogger)

    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=False,
        force=False,
        max_posts=0,
        post_id=[],
        csv_path=str(csv_path),
        image_routes_parquet=str(route_path),
        metadata_parquet=None,
        base_url_template=None,
        policy_preset="cut_700w",
        run_id="route-run",
        download_retries=0,
        upload_retries=0,
        success_log="success",
        failed_log="failed",
        crop_log="crop",
        state_file=str(tmp_path / "state.jsonl"),
        r2_prefix="cut",
        r2_max_pool_connections=1,
        upload_retry_base=0.0,
        adopt_legacy_state=False,
        download_workers=2,
        process_workers=1,
        upload_workers=1,
        post_workers=1,
        post_max_inflight=1,
        download_max_inflight=2,
        process_max_inflight=1,
        upload_max_inflight=1,
        http_pool_connections=2,
        download_connect_timeout=1.0,
        download_read_timeout=1.0,
        download_retry_base=0.0,
        http_adapter_retries=0,
    )

    result = pipeline.process_posts(args)

    assert result == 2
    assert sorted(FakeDownloadClient.urls) == [
        "https://porn-channel-data.mikolab.bid/123/2.webp",
        "https://pornstar-data.mikolab.bid/123/0.webp",
    ]
    assert sorted(FakeUploader.upload_calls) == [
        ("123", 0, "cut/123/0.webp"),
        ("123", 2, "cut/123/2.webp"),
    ]
    assert not any(call[0] == "456" for call in FakeUploader.upload_calls)
    assert any(
        record["post_id"] == "456" and record["stage"] == "image_routes"
        for record in logger_records["failed"]
    )


def test_completed_manifest_preserves_old_keys_even_with_force_and_only_downloads_needed_sample(
    tmp_path, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    csv_path = tmp_path / "detections.csv"
    route_path = tmp_path / "routes.parquet"
    completed_path = tmp_path / "completed.parquet"
    csv_path.write_text("fixture", encoding="utf-8")
    _write_image_routes(
        route_path,
        [
            _image_route_row("123", 0, "https://source.example/123/0.webp"),
            _image_route_row("123", 2, "https://source.example/123/2.webp"),
            _image_route_row("789", 0, "https://source.example/789/0.webp"),
        ],
    )
    completed_sha256, completed_rows = _write_completed_manifest(
        completed_path,
        [
            _completed_manifest_row("123", 0),
            _completed_manifest_row("789", 0),
        ],
    )
    detections = {
        "123": {
            0: DetectionRow(
                "123",
                0,
                True,
                parse_bboxes("[[0.9, 0.1, 0.98, 0.9]]"),
            )
        },
        "789": {0: DetectionRow("789", 0, False, [])},
    }
    monkeypatch.setattr(pipeline, "load_detection_samples", lambda *_: detections)
    monkeypatch.setattr(pipeline, "preflight_exception_cleanup", lambda: None)

    image_buffer = io.BytesIO()
    Image.new("RGB", (64, 64), "red").save(image_buffer, format="WEBP")
    payload = image_buffer.getvalue()

    class FakeDownloadClient:
        urls = []

        def __init__(self, **_kwargs):
            pass

        def download(self, url):
            self.urls.append(url)
            return payload, None

        def close(self):
            pass

    class FakeUploader:
        upload_calls = []

        def __init__(self, dry_run, r2_prefix, **_kwargs):
            self.dry_run = dry_run
            self.r2_prefix = r2_prefix
            self.endpoint = "https://account.r2.example"
            self.bucket = "target"
            self.destination_id = "destination"

        def make_key(self, post_id, image_index):
            return build_r2_key(self.r2_prefix, post_id, image_index)

        def upload(self, post_id, image_index, payload, retries, content_type):
            key = self.make_key(post_id, image_index)
            self.upload_calls.append((post_id, image_index, key))
            return True, key, None

    logger_records = {}

    class FakeLogger:
        def __init__(self, file_path, **_kwargs):
            self.records = logger_records.setdefault(file_path, [])

        def append(self, record):
            self.records.append(record)

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "DownloadClient", FakeDownloadClient)
    monkeypatch.setattr(pipeline, "R2UploadClient", FakeUploader)
    monkeypatch.setattr(pipeline, "JsonlAppendLogger", FakeLogger)

    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=False,
        force=True,
        max_posts=0,
        post_id=[],
        csv_path=str(csv_path),
        image_routes_parquet=str(route_path),
        completed_manifest_parquet=str(completed_path),
        expected_completed_manifest_sha256=completed_sha256,
        expected_completed_manifest_rows=completed_rows,
        metadata_parquet=None,
        base_url_template=None,
        policy_preset="cut_700w",
        run_id="preserve-run",
        download_retries=0,
        upload_retries=0,
        success_log="success",
        failed_log="failed",
        crop_log="crop",
        state_file=str(tmp_path / "state.jsonl"),
        r2_prefix="cut",
        r2_max_pool_connections=1,
        upload_retry_base=0.0,
        adopt_legacy_state=False,
        download_workers=2,
        process_workers=1,
        upload_workers=1,
        post_workers=1,
        post_max_inflight=1,
        download_max_inflight=2,
        process_max_inflight=1,
        upload_max_inflight=1,
        http_pool_connections=2,
        download_connect_timeout=1.0,
        download_read_timeout=1.0,
        download_retry_base=0.0,
        http_adapter_retries=0,
    )

    result = pipeline.process_posts(args)

    assert result == 0
    assert sorted(FakeDownloadClient.urls) == [
        "https://source.example/123/0.webp",
        "https://source.example/123/2.webp",
    ]
    assert FakeUploader.upload_calls == [("123", 2, "cut/123/2.webp")]
    completed_skip_records = [
        record
        for record in logger_records["crop"]
        if record.get("skip_source") == "completed_manifest"
    ]
    assert sorted(
        (record["post_id"], record["skipped_indices"])
        for record in completed_skip_records
    ) == [("123", [0]), ("789", [0])]
    assert "上传成功=1" in caplog.text
    assert "跳过=2" in caplog.text


def test_route_manifest_missing_detection_post_fails_before_clients(
    tmp_path, monkeypatch
) -> None:
    csv_path = tmp_path / "detections.csv"
    route_path = tmp_path / "routes.parquet"
    csv_path.write_text("fixture", encoding="utf-8")
    route_path.write_bytes(b"fixture")
    monkeypatch.setattr(
        pipeline,
        "load_detection_samples",
        lambda *_: {"123": {0: DetectionRow("123", 0, False, [])}},
    )
    monkeypatch.setattr(
        pipeline, "find_missing_route_posts", lambda *_: {"123"}
    )
    monkeypatch.setattr(
        pipeline,
        "DownloadClient",
        lambda **_: (_ for _ in ()).throw(AssertionError("预检前不应创建下载客户端")),
    )
    args = SimpleNamespace(
        verbose=False,
        _loaded_env_path="",
        dry_run=True,
        force=False,
        max_posts=0,
        post_id=[],
        csv_path=str(csv_path),
        image_routes_parquet=str(route_path),
        metadata_parquet=None,
        base_url_template=None,
        policy_preset="cut_700w",
        run_id=None,
        download_retries=0,
        upload_retries=0,
    )

    assert pipeline.process_posts(args) == 1
