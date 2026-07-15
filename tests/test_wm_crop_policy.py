import pytest

from wm_crop_policy import (
    BBoxNorm,
    CropConfig,
    CropStep,
    ImageCropPlan,
    ImageMeta,
    KeepBoxNorm,
    SampleDetection,
    _aggregate_sample_plans,
    infer_post_policy,
)


def _plan(image_id: str, steps: list[CropStep]) -> ImageCropPlan:
    return ImageCropPlan(
        image_id=image_id,
        applied=bool(steps),
        plan_type="single" if len(steps) == 1 else "two_stage",
        steps=steps,
        crop_rect_norm=(0.0, 0.0, 1.0, 1.0),
        score=0.9,
        confidence="high",
        reason="test",
    )


def test_cut_700w_caps_and_strategy_are_locked() -> None:
    cfg = CropConfig()

    assert cfg.max_cut_top_ratio == pytest.approx(0.09)
    assert cfg.max_cut_bottom_ratio == pytest.approx(0.15)
    assert cfg.max_cut_left_ratio == pytest.approx(0.10)
    assert cfg.max_cut_right_ratio == pytest.approx(0.10)
    assert cfg.strategy_mode == "ordered_priority"
    assert cfg.unified_post_strategy_from_samples is True
    assert cfg.direct_sample_bbox_strategy is True


def test_sample_plans_use_largest_canonical_cut_per_direction() -> None:
    cfg = CropConfig()
    plans = [
        _plan(
            "post_0",
            [CropStep("top", 0.04), CropStep("bottom", 0.10)],
        ),
        _plan(
            "post_1",
            [CropStep("top", 0.08), CropStep("bottom", 0.05)],
        ),
    ]

    cuts_px, _ = _aggregate_sample_plans(
        plans,
        {"post_0": (1536, 1536), "post_1": (1536, 1536)},
        cfg,
    )

    assert cuts_px["top"] == pytest.approx(0.08 * 1536)
    assert cuts_px["bottom"] == pytest.approx(0.10 * 1536)
    assert cuts_px["left"] == 0.0
    assert cuts_px["right"] == 0.0


def test_single_valid_sample_confidence_never_reaches_high() -> None:
    cfg = CropConfig()
    sample = SampleDetection(
        image_id="post_0",
        width=1536,
        height=1536,
        bboxes=[BBoxNorm(ymin=0.92, xmin=0.35, ymax=0.98, xmax=0.65)],
    )

    policy, plans = infer_post_policy(
        samples=[sample],
        all_images_meta=[ImageMeta(image_id="post_0", width=1536, height=1536)],
        keep_box=KeepBoxNorm(ymin=0.0, xmin=0.0, ymax=1.0, xmax=1.0),
        cfg=cfg,
        post_id="post",
    )

    assert policy.sample_count == 1
    assert policy.confidence != "high"
    assert plans["post_0"].confidence != "high"
