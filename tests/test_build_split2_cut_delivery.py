from __future__ import annotations

import pytest

from build_split2_cut_delivery import (
    CANONICAL_LABEL_CONTRACT,
    DEFAULT_R2_BASE_URL,
    build_cut_key,
    build_cut_url,
    normalize_r2_base_url,
)


def test_split2_uses_canonical_lowercase_label_contract() -> None:
    assert "post_labels.normalized_label" in CANONICAL_LABEL_CONTRACT
    assert "lower(trim(label_value))" in CANONICAL_LABEL_CONTRACT
    assert "原生" not in CANONICAL_LABEL_CONTRACT


def test_split2_cut_url_uses_requested_public_base() -> None:
    assert normalize_r2_base_url(
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com"
    ) == DEFAULT_R2_BASE_URL
    assert build_cut_url(DEFAULT_R2_BASE_URL, "10000050", 2) == (
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
        "cut/10000050/2.webp"
    )


def test_split2_cut_key_preserves_original_index() -> None:
    assert build_cut_key("10000050", 19) == "cut/10000050/19.webp"


@pytest.mark.parametrize(
    "value",
    [
        "http://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/",
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/?token=x",
        "https://pornstar-data.mikolab.bid/",
        "https://other.example/",
    ],
)
def test_split2_base_url_rejects_noncanonical_values(value: str) -> None:
    with pytest.raises(ValueError):
        normalize_r2_base_url(value)
