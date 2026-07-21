from pathlib import Path

import pytest

from build_split1_cut_delivery import (
    CANONICAL_LABEL_CONTRACT,
    DEFAULT_R2_BASE_URL,
    EXPECTED_BLOCKED_IMAGES,
    EXPECTED_DELIVERABLE_IMAGES,
    EXPECTED_NEW_STATE_IMAGES,
    EXPECTED_PROTECTED_IMAGES,
    EXPECTED_ROUTE_IMAGES,
    build_cut_key,
    build_cut_url,
    build_manifest_context,
    choose_image_name,
    normalize_r2_base_url,
    require_new_output_path,
)


def test_canonical_label_contract_is_explicit() -> None:
    assert "post_labels.normalized_label" in CANONICAL_LABEL_CONTRACT
    assert "lower(trim(label_value))" in CANONICAL_LABEL_CONTRACT
    assert "canonical 小写" in CANONICAL_LABEL_CONTRACT
    assert "原生" not in CANONICAL_LABEL_CONTRACT


def test_split1_manifest_context_includes_public_base_url(tmp_path: Path) -> None:
    context = build_manifest_context(
        r2_base_url=DEFAULT_R2_BASE_URL,
        first_group_parquet=tmp_path / "first.parquet",
        inventory_dir=tmp_path / "inventory",
        handoff_dir=tmp_path / "handoff",
    )
    assert context["public_base_url"] == DEFAULT_R2_BASE_URL


def test_cut_record_delivery_count_accounting() -> None:
    assert EXPECTED_DELIVERABLE_IMAGES == (
        EXPECTED_NEW_STATE_IMAGES + EXPECTED_PROTECTED_IMAGES
    )
    assert EXPECTED_ROUTE_IMAGES == (
        EXPECTED_DELIVERABLE_IMAGES + EXPECTED_BLOCKED_IMAGES
    )


def test_build_cut_key_preserves_original_image_index() -> None:
    assert build_cut_key("10000050", 20) == "cut/10000050/20.webp"


def test_build_cut_key_rejects_unsafe_post_id() -> None:
    with pytest.raises(ValueError, match="post_id"):
        build_cut_key("../10000050", 1)


def test_build_cut_key_rejects_negative_image_index() -> None:
    with pytest.raises(ValueError, match="image_index"):
        build_cut_key("10000050", -1)


def test_build_cut_url_uses_public_cdn_base() -> None:
    base_url = normalize_r2_base_url(
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com"
    )
    assert build_cut_url(base_url, "10000050", 2) == (
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
        "cut/10000050/2.webp"
    )


def test_public_cdn_base_rejects_r2_s3_api_url() -> None:
    with pytest.raises(ValueError, match="公开 CDN"):
        normalize_r2_base_url(
            "https://account.r2.cloudflarestorage.com/pornpics-cropped-v1/"
        )


@pytest.mark.parametrize(
    ("inventory_name", "actual_name", "image_index", "expected"),
    [
        ("source.jpg", "2.webp", 2, "source.jpg"),
        ("", "20.webp", 20, "20.webp"),
        (None, None, 7, "7.webp"),
    ],
)
def test_choose_image_name(
    inventory_name: str | None,
    actual_name: str | None,
    image_index: int,
    expected: str,
) -> None:
    assert choose_image_name(inventory_name, actual_name, image_index) == expected


def test_require_new_output_path_rejects_existing_nonempty_directory(
    tmp_path: Path,
) -> None:
    output = tmp_path / "delivery"
    output.mkdir()
    (output / "existing.txt").write_text("preserve", encoding="utf-8")

    with pytest.raises(FileExistsError, match="非空"):
        require_new_output_path(output)


def test_require_new_output_path_allows_missing_directory(tmp_path: Path) -> None:
    require_new_output_path(tmp_path / "new-delivery")


def test_require_new_output_path_allows_existing_empty_directory(
    tmp_path: Path,
) -> None:
    output = tmp_path / "empty-delivery"
    output.mkdir()
    require_new_output_path(output)
