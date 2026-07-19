import json

import pandas as pd
import pytest

from prepare_post_crop_routes import prepare_routes

def _write_source(path, rows) -> None:
    pd.DataFrame(rows).to_parquet(path, index=False)

def _row(
    post_id,
    image_index,
    url,
    *,
    location="media_primary",
    status="http_200",
    is_valid=True,
    http_status=200,
    image_name=None,
):
    return {
        "post_id": post_id,
        "image_index": image_index,
        "image_name": image_name,
        "actual_r2_url": url,
        "actual_r2_location": location,
        "actual_r2_url_status": status,
        "actual_r2_is_valid_r2_url": is_valid,
        "actual_r2_http_status": http_status,
    }

def test_prepare_routes_sorts_preserves_mixed_hosts_and_missing_evidence(
    tmp_path,
) -> None:
    source = tmp_path / "image_actual_r2_url.parquet"
    output = tmp_path / "post_image_routes.parquet"
    manifest = tmp_path / "post_image_routes.manifest.json"
    _write_source(
        source,
        [
            _row(
                20,
                2,
                "https://channel-data.example-media.test/20/2.webp",
                location="media_channel",
                image_name="original-name.jpg",
            ),
            _row(10, 1, "https://data.example-media.test/10/1.webp"),
            _row(
                20,
                0,
                "https://gallery-bondage-bukkake-lesbian-shemale.example-media.test/"
                "bondage/20/0.webp",
                location="bbls",
            ),
            _row(
                30,
                0,
                None,
                status="all_candidates_404",
                is_valid=False,
                http_status=None,
            ),
        ],
    )

    summary = prepare_routes(source, output, manifest)

    frame = pd.read_parquet(output)
    records = frame.to_dict("records")
    assert records[:3] == [
        {
            "post_id": "10",
            "image_index": 1,
            "image_name": "1.webp",
            "source_url": "https://data.example-media.test/10/1.webp",
            "source_location": "media_primary",
            "source_status": "http_200",
            "source_is_valid": True,
            "source_http_status": 200,
        },
        {
            "post_id": "20",
            "image_index": 0,
            "image_name": "0.webp",
            "source_url": (
                "https://gallery-bondage-bukkake-lesbian-shemale.example-media.test/"
                "bondage/20/0.webp"
            ),
            "source_location": "bbls",
            "source_status": "http_200",
            "source_is_valid": True,
            "source_http_status": 200,
        },
        {
            "post_id": "20",
            "image_index": 2,
            "image_name": "original-name.jpg",
            "source_url": "https://channel-data.example-media.test/20/2.webp",
            "source_location": "media_channel",
            "source_status": "http_200",
            "source_is_valid": True,
            "source_http_status": 200,
        },
    ]
    assert records[3]["post_id"] == "30"
    assert records[3]["image_index"] == 0
    assert records[3]["image_name"] == "0.webp"
    assert pd.isna(records[3]["source_url"])
    assert records[3]["source_status"] == "all_candidates_404"
    assert records[3]["source_is_valid"] is False
    assert pd.isna(records[3]["source_http_status"])
    assert summary["counts"] == {
        "image_rows": 4,
        "post_rows": 3,
        "available_image_rows": 3,
        "missing_image_rows": 1,
        "complete_post_rows": 2,
        "incomplete_post_rows": 1,
    }
    assert json.loads(manifest.read_text(encoding="utf-8"))["counts"] == summary[
        "counts"
    ]

def test_prepare_routes_rejects_duplicate_image_identity(tmp_path) -> None:
    source = tmp_path / "source.parquet"
    _write_source(
        source,
        [
            _row(10, 0, "https://a.example/10/0.webp"),
            _row(10, 0, "https://b.example/10/0.webp"),
        ],
    )

    with pytest.raises(ValueError, match="重复"):
        prepare_routes(
            source,
            tmp_path / "routes.parquet",
            tmp_path / "routes.manifest.json",
        )

def test_prepare_routes_rejects_non_http_200_selected_url(tmp_path) -> None:
    source = tmp_path / "source.parquet"
    _write_source(
        source,
        [
            _row(
                10,
                0,
                "https://a.example/10/0.webp",
                status="non_200",
                is_valid=False,
                http_status=404,
            )
        ],
    )

    with pytest.raises(ValueError, match="HTTP 200"):
        prepare_routes(
            source,
            tmp_path / "routes.parquet",
            tmp_path / "routes.manifest.json",
        )

def test_prepare_routes_refuses_to_overwrite_existing_artifacts(tmp_path) -> None:
    source = tmp_path / "source.parquet"
    output = tmp_path / "routes.parquet"
    manifest = tmp_path / "routes.manifest.json"
    _write_source(source, [_row(10, 0, "https://a.example/10/0.webp")])
    output.write_bytes(b"existing")

    with pytest.raises(FileExistsError):
        prepare_routes(source, output, manifest)
