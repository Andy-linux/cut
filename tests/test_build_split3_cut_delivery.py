from __future__ import annotations

from build_split3_cut_delivery import DEFAULT_R2_BASE_URL


def test_split3_uses_target_bucket_public_cdn() -> None:
    assert DEFAULT_R2_BASE_URL == (
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
    )
