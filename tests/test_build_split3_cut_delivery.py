from __future__ import annotations

from build_split3_cut_delivery import CANONICAL_LABEL_CONTRACT, DEFAULT_R2_BASE_URL


def test_split3_uses_canonical_lowercase_label_contract() -> None:
    assert "post_labels.normalized_label" in CANONICAL_LABEL_CONTRACT
    assert "lower(trim(label_value))" in CANONICAL_LABEL_CONTRACT
    assert "原生" not in CANONICAL_LABEL_CONTRACT


def test_split3_uses_target_bucket_public_cdn() -> None:
    assert DEFAULT_R2_BASE_URL == (
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
    )
