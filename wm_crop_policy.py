#!/usr/bin/env python3
"""post级水印裁切策略模块。

目标：
- 每个post仅基于1~2张抽检图的水印bbox，推断整组图片可复用的裁切策略。
- 支持四方向裁切（left/right/top/bottom）与多步裁切（最多三刀）。
- 强约束：任何裁切都不能越过最小保留框（keep_box）。

说明：
- 本模块仅负责"策略推断 + 裁切决策"，不包含编码/上传逻辑。
- bbox输入为归一化坐标(ymin, xmin, ymax, xmax)。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, List, Literal, Optional, Tuple, cast

if TYPE_CHECKING:
    from PIL import Image as PilImage


Direction = Literal["left", "right", "top", "bottom"]
Orientation = Literal["horizontal", "vertical", "uncertain"]
AspectBucket = Literal["landscape", "portrait", "square"]
AspectCompensationMode = Literal["off", "expand_only"]
StrategyMode = Literal["score_search", "ordered_priority"]


@dataclass
class BBoxNorm:
    """归一化bbox。"""

    ymin: float
    xmin: float
    ymax: float
    xmax: float
    score: float = 1.0


@dataclass
class KeepBoxNorm:
    """归一化最小保留框，最终裁切结果必须覆盖该区域。"""

    ymin: float
    xmin: float
    ymax: float
    xmax: float


@dataclass
class SampleDetection:
    """抽检样本（单图）的检测结果。"""

    image_id: str
    width: int
    height: int
    bboxes: List[BBoxNorm]


@dataclass
class ImageMeta:
    """目标图基础信息。"""

    image_id: str
    width: int
    height: int


@dataclass
class TemplateBox:
    """post级模板框（由样本聚合得到）。"""

    # 命名：anchor_h_side = 水平方向锚点（left/right），anchor_v_side = 垂直方向锚点（top/bottom）
    anchor_h_side: Literal["left", "right"]
    anchor_v_side: Literal["top", "bottom"]
    margin_h_px: float    # 到水平锚点边的像素边距（canonical空间）
    margin_v_px: float    # 到垂直锚点边的像素边距（canonical空间）
    box_w_px: float
    box_h_px: float
    fallback_bbox_norm: BBoxNorm
    weight: float
    reliability: float
    aspect_bucket: AspectBucket  # 聚合该模板的样本宽高比档位
    source_aspect_ratio: float


@dataclass
class CropStep:
    """单步裁切动作。"""

    direction: Direction
    cut_ratio: float


@dataclass
class ImageCropPlan:
    """单图裁切规划结果。"""

    image_id: str
    applied: bool
    plan_type: Literal["none", "single", "two_stage", "multi_stage"]
    steps: List[CropStep]
    crop_rect_norm: Tuple[float, float, float, float]  # (top, left, bottom, right)
    score: float
    confidence: Literal["low", "medium", "high"]
    reason: str
    predicted_bboxes: List[BBoxNorm] = field(default_factory=list)


@dataclass
class PostPolicy:
    """post级策略结果。"""

    post_id: str
    sample_count: int
    templates: List[TemplateBox]
    reliability: float
    confidence: Literal["low", "medium", "high"]
    notes: str


@dataclass
class CropConfig:
    """策略配置（默认参数，假设无极端宽高比图片）。"""

    canonical_long_edge: int = 1536
    edge_1536_tolerance: int = 2

    # 宽高比分档阈值：ratio = w/h
    # ratio >= landscape_th -> landscape，ratio <= 1/landscape_th -> portrait，其余 square
    aspect_landscape_th: float = 1.2

    # 动态补偿机制默认关闭（按需求禁用）
    aspect_compensation_mode: AspectCompensationMode = "off"
    aspect_compensation_gain: float = 0.6
    aspect_compensation_max_expand: float = 1.6
    aspect_compensation_ratio_eps: float = 0.03

    # 横切(top/bottom)跨横竖图比例补偿：
    # - source portrait -> target landscape: 增加裁切量
    # - source landscape -> target portrait: 减少裁切量
    # 仅作用于canonical像素换算到目标图比例阶段，不涉及bbox扩张。
    enable_horizontal_cross_orientation_compensation: bool = True
    horizontal_cross_orientation_compensation_gain: float = 0.35
    horizontal_cross_orientation_min_factor: float = 0.82
    horizontal_cross_orientation_max_factor: float = 1.22

    bbox_score_threshold: float = 0.05
    min_bbox_area: float = 0.0005
    max_bbox_area: float = 0.25

    max_template_boxes: int = 2
    min_group_weight_ratio: float = 0.35

    canonical_projection_weight: float = 0.75
    min_canonical_weight: float = 0.25
    max_canonical_weight: float = 0.95

    min_cut_ratio: float = 0.01
    max_cut_ratio: float = 0.30
    max_cut_top_ratio: float = 0.09
    max_cut_bottom_ratio: float = 0.15
    max_cut_left_ratio: float = 0.10
    max_cut_right_ratio: float = 0.10
    auto_keep_box_from_caps: bool = True
    safe_margin_norm: float = 0.002

    removal_weight: float = 0.68
    content_weight: float = 0.24
    prior_weight: float = 0.12
    full_remove_bonus: float = 0.12
    step_penalty: float = 0.04
    two_stage_improve_margin: float = 0.03

    orientation_ratio_th: float = 1.35
    edge_band_norm: float = 0.20

    # _bbox_weight 内部权重参数
    bbox_weight_score_floor: float = 0.05
    bbox_weight_area_base: float = 0.5
    bbox_weight_area_scale: float = 0.5

    # 先验得分内部权重
    prior_edge_w: float = 0.7
    prior_orient_w: float = 0.3
    prior_orient_match: float = 1.0
    prior_orient_mismatch: float = -0.4

    min_output_width: int = 320
    min_output_height: int = 320
    min_apply_score: float = 0.05

    # 裁切搜索策略
    strategy_mode: StrategyMode = "ordered_priority"
    crop_direction_order: Tuple[Direction, Direction, Direction, Direction] = ("bottom", "top", "left", "right")
    score_tie_eps: float = 1e-6

    # post统一策略：基于抽检样本先算单图方案，再做综合（大值）
    unified_post_strategy_from_samples: bool = True
    direct_sample_bbox_strategy: bool = True
    single_cut_preferred: bool = False
    single_cut_parallel_long_edge_only: bool = True

    # 多刀候选与必要性判定（默认保守）
    enable_three_cut_candidates: bool = True
    enable_four_cut_candidates: bool = True
    max_candidate_steps: int = 4
    removed_ratio_tie_eps: float = 0.015
    valid_removed_ratio_tie_eps: float = 0.01
    valid_full_removed_ratio_tie_eps: float = 0.005
    cut_area_tie_ratio: float = 0.003
    invalid_hard_zone_overlap_ratio: float = 0.5
    invalid_hard_zone_overlap_eps: float = 1e-6

    # 样本统一策略方向过滤：仅保留超过该比例阈值的方向，抑制噪声小刀
    aggregate_min_effective_cut_ratio: float = 0.01


@dataclass
class _AnchorObservation:
    """内部结构：单个bbox的锚点观测。"""

    anchor_h_side: Literal["left", "right"]
    anchor_v_side: Literal["top", "bottom"]
    margin_h_px: float
    margin_v_px: float
    box_w_px: float
    box_h_px: float
    norm_bbox: BBoxNorm
    weight: float
    reliability: float
    aspect_bucket: AspectBucket
    source_aspect_ratio: float


@dataclass
class _CutResult:
    """内部：单组裁切方案的评估结果。"""

    valid: bool
    score: float
    cuts: Dict[str, float]
    rect: Tuple[float, float, float, float]
    removed_ratio: float = 0.0
    valid_target_weight: float = 0.0
    valid_removed_ratio: float = 0.0
    valid_full_removed_ratio: float = 0.0
    content_loss: float = 0.0


EPS = 1e-9


def infer_post_policy(
    samples: List[SampleDetection],
    all_images_meta: List[ImageMeta],
    keep_box: KeepBoxNorm,
    cfg: Optional[CropConfig] = None,
    post_id: str = "",
) -> Tuple[PostPolicy, Dict[str, ImageCropPlan]]:
    """根据post抽检样本推断整组图策略，并输出每张图的裁切方案。

    Args:
        samples: 抽检样本，建议1~2张。
        all_images_meta: 该post所有目标图尺寸信息。
        keep_box: 最小保留框（硬约束）。
        cfg: 策略配置。
        post_id: post标识。

    Returns:
        (post_policy, per_image_plan)
    """
    config = cfg or CropConfig()
    keep = _resolve_keep_box(_sanitize_keep_box(keep_box), config)

    observations: List[_AnchorObservation] = []
    valid_sample_count = 0
    sample_reliability_values: List[float] = []

    for sample in samples:
        sample_rel = _sample_path_reliability(sample.width, sample.height, config)
        valid_boxes = 0
        for raw_bbox in sample.bboxes:
            bbox = _sanitize_bbox(raw_bbox)
            if bbox is None:
                continue
            area = _bbox_area_norm(bbox)
            if area < config.min_bbox_area or area > config.max_bbox_area:
                continue
            if bbox.score < config.bbox_score_threshold:
                continue

            obs = _build_observation(sample.width, sample.height, bbox, sample_rel, config)
            if obs is not None:
                observations.append(obs)
                valid_boxes += 1

        if valid_boxes > 0:
            valid_sample_count += 1
            sample_reliability_values.append(sample_rel)

    if not observations:
        empty_policy = PostPolicy(
            post_id=post_id,
            sample_count=0,
            templates=[],
            reliability=0.0,
            confidence="low",
            notes="无有效样本bbox，默认不裁切",
        )
        plans: Dict[str, ImageCropPlan] = {}
        for meta in all_images_meta:
            plans[meta.image_id] = _no_crop_plan(meta.image_id, "无可用水印样本")
        return empty_policy, plans

    templates, consistency = _build_templates(observations, config)
    avg_sample_rel = sum(sample_reliability_values) / max(len(sample_reliability_values), 1)
    sample_strength = min(1.0, valid_sample_count / 2.0)

    reliability = _clamp01(0.40 * sample_strength + 0.35 * avg_sample_rel + 0.25 * consistency)

    # P5：单样本置信度上限 medium
    policy_conf = _confidence_from_value(reliability, cap_high=(valid_sample_count >= 2))

    policy = PostPolicy(
        post_id=post_id,
        sample_count=valid_sample_count,
        templates=templates,
        reliability=reliability,
        confidence=policy_conf,
        notes=(
            "策略：直接基于样本检测bbox与分辨率计算像素裁切（已启用横切跨横竖比例补偿）"
            if config.direct_sample_bbox_strategy
            else "策略：1536规范像素空间主导，归一化兜底融合；按宽高比分档聚合模板"
        ),
    )

    plans = {}
    if config.unified_post_strategy_from_samples:
        if config.direct_sample_bbox_strategy:
            sample_plans: List[ImageCropPlan] = []
            sample_size_map: Dict[str, Tuple[int, int]] = {}

            for sample in samples:
                sample_size_map[sample.image_id] = (sample.width, sample.height)
                sample_plan = decide_crop_for_image(
                    predicted_bboxes=sample.bboxes,
                    image_width=sample.width,
                    image_height=sample.height,
                    keep_box=keep,
                    cfg=config,
                    image_id=sample.image_id,
                )
                sample_plans.append(sample_plan)

            canonical_cuts_px, cut_source_ratios = _aggregate_sample_plans(sample_plans, sample_size_map, config)
            if _canonical_cut_step_count(canonical_cuts_px) <= 0:
                policy.notes += "；样本综合后无有效裁切，整组不裁"
                for meta in all_images_meta:
                    plans[meta.image_id] = _no_crop_plan(meta.image_id, "样本综合策略无有效裁切")
                return policy, plans

            unified_score = _aggregate_sample_plan_score(sample_plans)
            policy.notes += "；直接使用样本检测bbox像素裁切并综合大值，生成post统一裁切策略（横切跨横竖比例补偿生效）"

            for meta in all_images_meta:
                target_cuts = _canonical_cuts_to_target_ratios(
                    canonical_cuts_px,
                    meta.width,
                    meta.height,
                    config,
                    source_aspect_ratio_by_direction=cut_source_ratios,
                )
                plan = _build_plan_from_fixed_cuts(
                    fixed_cuts=target_cuts,
                    predicted_bboxes=[],
                    image_width=meta.width,
                    image_height=meta.height,
                    keep=keep,
                    cfg=config,
                    image_id=meta.image_id,
                    reference_score=unified_score,
                    reason="post统一策略（样本bbox像素裁切综合大值）",
                )

                score_unit = _clamp01(plan.score)
                combined = _clamp01(0.60 * reliability + 0.40 * score_unit)
                plan.confidence = _confidence_from_value(combined, cap_high=(valid_sample_count >= 2))
                plans[meta.image_id] = plan

            return policy, plans

        sample_plans = []
        for sample in samples:
            sample_predicted = _predict_bboxes_for_image(templates, sample.width, sample.height, config)
            sample_plan = decide_crop_for_image(
                predicted_bboxes=sample_predicted,
                image_width=sample.width,
                image_height=sample.height,
                keep_box=keep,
                cfg=config,
                image_id=sample.image_id,
            )
            sample_plans.append(sample_plan)

        unified_cuts, unified_cut_source_ratios = _aggregate_sample_plans(sample_plans, {}, config)

        if _canonical_cut_step_count(unified_cuts) <= 0:
            policy.notes += "；样本综合后无有效裁切，整组不裁"
            for meta in all_images_meta:
                plans[meta.image_id] = _no_crop_plan(meta.image_id, "样本综合策略无有效裁切")
            return policy, plans

        policy.notes += "；按样本方案综合大值，生成post统一裁切策略"

        for meta in all_images_meta:
            predicted = _predict_bboxes_for_image(templates, meta.width, meta.height, config)
            target_cuts = _canonical_cuts_to_target_ratios(
                unified_cuts,
                meta.width,
                meta.height,
                config,
                source_aspect_ratio_by_direction=unified_cut_source_ratios,
            )
            plan = _build_plan_from_fixed_cuts(
                fixed_cuts=target_cuts,
                predicted_bboxes=predicted,
                image_width=meta.width,
                image_height=meta.height,
                keep=keep,
                cfg=config,
                image_id=meta.image_id,
            )

            score_unit = _clamp01(plan.score)
            combined = _clamp01(0.60 * reliability + 0.40 * score_unit)
            plan.confidence = _confidence_from_value(combined, cap_high=(valid_sample_count >= 2))
            plans[meta.image_id] = plan

        return policy, plans

    for meta in all_images_meta:
        predicted = _predict_bboxes_for_image(templates, meta.width, meta.height, config)

        plan = decide_crop_for_image(
            predicted_bboxes=predicted,
            image_width=meta.width,
            image_height=meta.height,
            keep_box=keep,
            cfg=config,
            image_id=meta.image_id,
        )

        score_unit = _clamp01(plan.score)
        combined = _clamp01(0.60 * reliability + 0.40 * score_unit)
        plan.confidence = _confidence_from_value(combined, cap_high=(valid_sample_count >= 2))
        plans[meta.image_id] = plan

    return policy, plans


def project_bbox_to_image(
    template: TemplateBox,
    image_width: int,
    image_height: int,
    cfg: Optional[CropConfig] = None,
) -> Optional[BBoxNorm]:
    """把post模板框投影到任意目标图，返回归一化bbox。

    先走1536规范像素投影，再与fallback归一化框做加权融合。
    """
    config = cfg or CropConfig()
    if image_width <= 0 or image_height <= 0:
        return None

    scale = _canonical_scale(image_width, image_height, config)
    cw = image_width * scale
    ch = image_height * scale

    if template.anchor_h_side == "left":
        x1 = template.margin_h_px
        x2 = x1 + template.box_w_px
    else:
        x2 = cw - template.margin_h_px
        x1 = x2 - template.box_w_px

    if template.anchor_v_side == "top":
        y1 = template.margin_v_px
        y2 = y1 + template.box_h_px
    else:
        y2 = ch - template.margin_v_px
        y1 = y2 - template.box_h_px

    x1 = _clamp(x1, 0.0, cw)
    x2 = _clamp(x2, 0.0, cw)
    y1 = _clamp(y1, 0.0, ch)
    y2 = _clamp(y2, 0.0, ch)

    if x2 <= x1 or y2 <= y1:
        return _sanitize_bbox(template.fallback_bbox_norm)

    projected = BBoxNorm(
        ymin=y1 / max(ch, EPS),
        xmin=x1 / max(cw, EPS),
        ymax=y2 / max(ch, EPS),
        xmax=x2 / max(cw, EPS),
        score=template.weight,
    )

    weight = _compute_canonical_weight(image_width, image_height, template.reliability, config)
    merged = BBoxNorm(
        ymin=weight * projected.ymin + (1.0 - weight) * template.fallback_bbox_norm.ymin,
        xmin=weight * projected.xmin + (1.0 - weight) * template.fallback_bbox_norm.xmin,
        ymax=weight * projected.ymax + (1.0 - weight) * template.fallback_bbox_norm.ymax,
        xmax=weight * projected.xmax + (1.0 - weight) * template.fallback_bbox_norm.xmax,
        score=min(1.0, max(template.weight, template.fallback_bbox_norm.score)),
    )
    merged_clean = _sanitize_bbox(merged)
    if merged_clean is None:
        return None

    # 按需求禁用动态补偿：直接返回融合结果，不做宽高比扩增补偿。
    return merged_clean


def decide_crop_for_image(
    predicted_bboxes: List[BBoxNorm],
    image_width: int,
    image_height: int,
    keep_box: KeepBoxNorm,
    cfg: Optional[CropConfig] = None,
    image_id: str = "",
) -> ImageCropPlan:
    """为单图选择裁切策略（无裁切 / 单步 / 多步）。"""
    config = cfg or CropConfig()
    keep = _resolve_keep_box(_sanitize_keep_box(keep_box), config)
    direction_order = _normalized_direction_order(config)

    bboxes = []
    for bbox in predicted_bboxes:
        clean = _sanitize_bbox(bbox)
        if clean is None:
            continue
        area = _bbox_area_norm(clean)
        if area < config.min_bbox_area or area > config.max_bbox_area:
            continue
        bboxes.append(clean)

    if not bboxes:
        return _no_crop_plan(image_id, "无有效预测bbox", predicted_bboxes)

    none_cuts: Dict[str, float] = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
    best_none = _evaluate_cuts(none_cuts, bboxes, image_width, image_height, keep, config)

    candidates = _enumerate_cut_candidates(
        bboxes=bboxes,
        image_width=image_width,
        image_height=image_height,
        keep=keep,
        cfg=config,
        direction_order=direction_order,
    )

    winner: Optional[_CutResult] = None
    for result in candidates:
        if (
            result.score < config.min_apply_score
            and result.valid_removed_ratio <= best_none.valid_removed_ratio + config.score_tie_eps
            and result.valid_full_removed_ratio <= best_none.valid_full_removed_ratio + config.score_tie_eps
        ):
            continue

        if config.strategy_mode == "ordered_priority":
            better = _is_better_ordered_result(
                candidate=result,
                current=winner,
                image_width=image_width,
                image_height=image_height,
                cfg=config,
                direction_order=direction_order,
            )
        else:
            better = _is_better_score_result(
                candidate=result,
                current=winner,
                image_width=image_width,
                image_height=image_height,
                cfg=config,
                direction_order=direction_order,
            )

        if better:
            winner = result

    if winner is None or winner.valid_removed_ratio <= best_none.valid_removed_ratio + config.score_tie_eps:
        return _no_crop_plan(image_id, "收益不足或受约束限制", bboxes)

    plan_type: Literal["none", "single", "two_stage", "multi_stage"] = "single"
    step_count = _step_count_from_cuts(winner.cuts)
    if step_count >= 3:
        plan_type = "multi_stage"
    elif step_count >= 2:
        plan_type = "two_stage"

    steps = []
    for direction in direction_order:
        cut = winner.cuts[direction]
        if cut > 0:
            steps.append(CropStep(direction=direction, cut_ratio=cut))

    conf = _confidence_from_value(_clamp01(winner.score))

    reason = "按固定顺序选择去水印最省裁切方案" if config.strategy_mode == "ordered_priority" else "已选择最优裁切方案"

    return ImageCropPlan(
        image_id=image_id,
        applied=True,
        plan_type=plan_type,
        steps=steps,
        crop_rect_norm=winner.rect,
        score=winner.score,
        confidence=conf,
        reason=reason,
        predicted_bboxes=bboxes,
    )


def _predict_bboxes_for_image(
    templates: List[TemplateBox],
    image_width: int,
    image_height: int,
    cfg: CropConfig,
) -> List[BBoxNorm]:
    """按模板预测某尺寸图像上的bbox列表。"""
    target_bucket = _aspect_ratio_bucket(image_width, image_height, cfg)
    matched_templates = [t for t in templates if t.aspect_bucket == target_bucket]
    if not matched_templates:
        matched_templates = templates

    predicted: List[BBoxNorm] = []
    for template in matched_templates:
        projected = project_bbox_to_image(template, image_width, image_height, cfg)
        if projected is not None:
            predicted.append(projected)

    return predicted


def _aggregate_sample_plans(
    sample_plans: List[ImageCropPlan],
    sample_size_map: Dict[str, Tuple[int, int]],
    cfg: CropConfig,
) -> Tuple[Dict[str, float], Dict[str, float]]:
    """把样本图方案聚合为canonical像素裁切量（综合大值并保留多方向）。"""
    aggregated_canonical_px: Dict[str, float] = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
    source_aspect_ratio_by_direction: Dict[str, float] = {}
    for plan in sample_plans:
        cuts = _cuts_from_plan(plan)
        size = sample_size_map.get(plan.image_id)

        if size is None or size[0] <= 0 or size[1] <= 0:
            # 兼容旧分支：若没有尺寸信息，则按canonical长边比例近似
            for direction in ["left", "right", "top", "bottom"]:
                ratio_cut = cuts[direction]
                canonical_px = ratio_cut * cfg.canonical_long_edge
                if canonical_px > aggregated_canonical_px[direction] + EPS:
                    aggregated_canonical_px[direction] = canonical_px
                    source_aspect_ratio_by_direction.pop(direction, None)
            continue

        width, height = size
        scale = _canonical_scale(width, height, cfg)
        source_aspect_ratio = _image_aspect_ratio(width, height)
        for direction in ["left", "right", "top", "bottom"]:
            ratio_cut = cuts[direction]
            if ratio_cut <= 0.0:
                continue
            axis_px = float(height) if direction in ("top", "bottom") else float(width)
            cut_px = ratio_cut * axis_px
            canonical_px = cut_px * scale
            if canonical_px > aggregated_canonical_px[direction] + EPS:
                aggregated_canonical_px[direction] = canonical_px
                source_aspect_ratio_by_direction[direction] = source_aspect_ratio

    min_effective_cut_px = max(0.0, cfg.aggregate_min_effective_cut_ratio) * cfg.canonical_long_edge
    for direction in ["left", "right", "top", "bottom"]:
        if aggregated_canonical_px[direction] < min_effective_cut_px - EPS:
            aggregated_canonical_px[direction] = 0.0
            source_aspect_ratio_by_direction.pop(direction, None)

    # 应用方向上限，先换算为canonical像素上限
    for direction in ["left", "right", "top", "bottom"]:
        cap_ratio = min(cfg.max_cut_ratio, _direction_cut_cap(direction, cfg))
        cap_px = cap_ratio * cfg.canonical_long_edge
        aggregated_canonical_px[direction] = _clamp(aggregated_canonical_px[direction], 0.0, cap_px)
        if aggregated_canonical_px[direction] <= EPS:
            source_aspect_ratio_by_direction.pop(direction, None)

    return aggregated_canonical_px, source_aspect_ratio_by_direction


def _canonical_cut_step_count(canonical_cuts_px: Dict[str, float]) -> int:
    return sum(1 for value in canonical_cuts_px.values() if value > 0.0)


def _dominant_long_edge_axis(sample_size_map: Dict[str, Tuple[int, int]]) -> Literal["horizontal", "vertical"]:
    """根据样本尺寸判断长边主导方向。"""
    horizontal = 0
    vertical = 0
    for width, height in sample_size_map.values():
        if width >= height:
            horizontal += 1
        else:
            vertical += 1
    return "horizontal" if horizontal >= vertical else "vertical"


def _aggregate_sample_plan_score(sample_plans: List[ImageCropPlan]) -> float:
    """样本方案分数聚合（取大值，体现保守去除）。"""
    scores = [plan.score for plan in sample_plans if plan.applied]
    if not scores:
        return 0.0
    return max(scores)


def _canonical_cuts_to_target_ratios(
    canonical_cuts_px: Dict[str, float],
    image_width: int,
    image_height: int,
    cfg: CropConfig,
    source_aspect_ratio_by_direction: Optional[Dict[str, float]] = None,
) -> Dict[str, float]:
    """将canonical像素裁切量换算到目标图的方向裁切比例。"""
    cuts: Dict[str, float] = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
    if image_width <= 0 or image_height <= 0:
        return cuts

    scale = _canonical_scale(image_width, image_height, cfg)
    for direction in ["left", "right", "top", "bottom"]:
        canonical_px = max(0.0, canonical_cuts_px.get(direction, 0.0))
        if canonical_px <= 0.0:
            continue

        cut_px = canonical_px / max(scale, EPS)
        if direction in ("top", "bottom"):
            source_aspect_ratio = None
            if source_aspect_ratio_by_direction is not None:
                source_aspect_ratio = source_aspect_ratio_by_direction.get(direction)
            factor = _horizontal_cross_orientation_compensation_factor(
                source_aspect_ratio,
                image_width,
                image_height,
                cfg,
            )
            cut_px *= factor
        axis_px = float(image_height) if direction in ("top", "bottom") else float(image_width)
        ratio = cut_px / max(axis_px, EPS)
        cap = min(cfg.max_cut_ratio, _direction_cut_cap(direction, cfg))
        cuts[direction] = _clamp(ratio, 0.0, cap)

    return cuts


def _cuts_from_plan(plan: ImageCropPlan) -> Dict[str, float]:
    """从ImageCropPlan提取四方向裁切量。"""
    cuts: Dict[str, float] = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
    if not plan.applied:
        return cuts

    for step in plan.steps:
        cuts[step.direction] = max(cuts[step.direction], step.cut_ratio)

    return cuts


def _build_plan_from_fixed_cuts(
    fixed_cuts: Dict[str, float],
    predicted_bboxes: List[BBoxNorm],
    image_width: int,
    image_height: int,
    keep: KeepBoxNorm,
    cfg: CropConfig,
    image_id: str,
    reference_score: float = 0.0,
    reason: str = "post统一策略（样本方案综合大值）",
) -> ImageCropPlan:
    """使用固定裁切量生成单图方案（用于post统一策略落图）。"""
    direction_order = _normalized_direction_order(cfg)
    safe_cuts: Dict[str, float] = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
    for direction in ["left", "right", "top", "bottom"]:
        cap = min(cfg.max_cut_ratio, _direction_cut_cap(direction, cfg))
        safe_cuts[direction] = _clamp(fixed_cuts.get(direction, 0.0), 0.0, cap)

    steps: List[CropStep] = []
    for direction in direction_order:
        cut = safe_cuts.get(direction, 0.0)
        if cut > 0.0:
            steps.append(CropStep(direction=direction, cut_ratio=cut))

    if not steps:
        return _no_crop_plan(image_id, "统一策略无裁切动作")

    bboxes = []
    for bbox in predicted_bboxes:
        clean = _sanitize_bbox(bbox)
        if clean is None:
            continue
        area = _bbox_area_norm(clean)
        if area < cfg.min_bbox_area or area > cfg.max_bbox_area:
            continue
        bboxes.append(clean)

    if bboxes:
        eval_result = _evaluate_cuts(safe_cuts, bboxes, image_width, image_height, keep, cfg)
        if not eval_result.valid:
            return _no_crop_plan(image_id, "统一策略受约束限制（keep_box/尺寸）", bboxes)

        if eval_result.valid_removed_ratio <= cfg.score_tie_eps and reference_score <= cfg.score_tie_eps:
            return _no_crop_plan(image_id, "统一策略对该图无有效去水印收益", bboxes)

        score_value = max(eval_result.score, reference_score)
        rect_value = eval_result.rect
    else:
        rect_value = _rect_from_cuts(safe_cuts)
        if not _is_rect_valid_for_output(rect_value, image_width, image_height, keep, cfg):
            return _no_crop_plan(image_id, "统一策略受约束限制（keep_box/尺寸）")
        score_value = max(reference_score, cfg.min_apply_score)

    plan_type: Literal["none", "single", "two_stage", "multi_stage"] = "single"
    if len(steps) >= 3:
        plan_type = "multi_stage"
    elif len(steps) >= 2:
        plan_type = "two_stage"

    return ImageCropPlan(
        image_id=image_id,
        applied=True,
        plan_type=plan_type,
        steps=steps,
        crop_rect_norm=rect_value,
        score=score_value,
        confidence=_confidence_from_value(_clamp01(score_value)),
        reason=reason,
        predicted_bboxes=bboxes,
    )


def _enumerate_cut_candidates(
    bboxes: List[BBoxNorm],
    image_width: int,
    image_height: int,
    keep: KeepBoxNorm,
    cfg: CropConfig,
    direction_order: List[Direction],
) -> List[_CutResult]:
    """按既定顺序枚举单步、两步、三步与四步裁切候选。"""
    candidates: List[_CutResult] = []
    candidate_cuts_by_direction: Dict[Direction, List[float]] = {}
    for direction in ["left", "right", "top", "bottom"]:
        candidate_cuts_by_direction[cast(Direction, direction)] = _candidate_cuts(direction, bboxes, keep, cfg)

    # 单步：严格按 direction_order
    for direction in direction_order:
        for cut in candidate_cuts_by_direction[direction]:
            if cut < cfg.min_cut_ratio:
                continue
            cuts = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
            cuts[direction] = cut
            result = _evaluate_cuts(cuts, bboxes, image_width, image_height, keep, cfg)
            if result.valid:
                candidates.append(result)

    if cfg.max_candidate_steps < 2:
        return candidates

    # 两步：先横向(bottom/top)，再纵向(left/right)
    horizontal_dirs: List[Direction] = [cast(Direction, d) for d in direction_order if d in ("bottom", "top")]
    vertical_dirs: List[Direction] = [cast(Direction, d) for d in direction_order if d in ("left", "right")]

    for h_dir in horizontal_dirs:
        h_cuts = candidate_cuts_by_direction[h_dir]
        for v_dir in vertical_dirs:
            v_cuts = candidate_cuts_by_direction[v_dir]
            for h_cut in h_cuts:
                if h_cut < cfg.min_cut_ratio:
                    continue
                for v_cut in v_cuts:
                    if v_cut < cfg.min_cut_ratio:
                        continue
                    cuts = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
                    cuts[h_dir] = h_cut
                    cuts[v_dir] = v_cut
                    result = _evaluate_cuts(cuts, bboxes, image_width, image_height, keep, cfg)
                    if result.valid:
                        candidates.append(result)

    if not cfg.enable_three_cut_candidates or cfg.max_candidate_steps < 3:
        return candidates

    three_cut_sets: List[Tuple[Direction, Direction, Direction]] = [
        ("top", "bottom", "left"),
        ("top", "bottom", "right"),
        ("left", "right", "top"),
        ("left", "right", "bottom"),
    ]

    for d1, d2, d3 in three_cut_sets:
        cuts1 = candidate_cuts_by_direction[d1]
        cuts2 = candidate_cuts_by_direction[d2]
        cuts3 = candidate_cuts_by_direction[d3]
        for c1 in cuts1:
            if c1 < cfg.min_cut_ratio:
                continue
            for c2 in cuts2:
                if c2 < cfg.min_cut_ratio:
                    continue
                for c3 in cuts3:
                    if c3 < cfg.min_cut_ratio:
                        continue
                    cuts = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
                    cuts[d1] = c1
                    cuts[d2] = c2
                    cuts[d3] = c3
                    result = _evaluate_cuts(cuts, bboxes, image_width, image_height, keep, cfg)
                    if result.valid:
                        candidates.append(result)

    if not cfg.enable_four_cut_candidates or cfg.max_candidate_steps < 4:
        return candidates

    d1, d2, d3, d4 = ("top", "bottom", "left", "right")
    cuts1 = candidate_cuts_by_direction[d1]
    cuts2 = candidate_cuts_by_direction[d2]
    cuts3 = candidate_cuts_by_direction[d3]
    cuts4 = candidate_cuts_by_direction[d4]

    for c1 in cuts1:
        if c1 < cfg.min_cut_ratio:
            continue
        for c2 in cuts2:
            if c2 < cfg.min_cut_ratio:
                continue
            for c3 in cuts3:
                if c3 < cfg.min_cut_ratio:
                    continue
                for c4 in cuts4:
                    if c4 < cfg.min_cut_ratio:
                        continue
                    cuts = {"left": 0.0, "right": 0.0, "top": 0.0, "bottom": 0.0}
                    cuts[d1] = c1
                    cuts[d2] = c2
                    cuts[d3] = c3
                    cuts[d4] = c4
                    result = _evaluate_cuts(cuts, bboxes, image_width, image_height, keep, cfg)
                    if result.valid:
                        candidates.append(result)

    return candidates


def _is_better_ordered_result(
    candidate: _CutResult,
    current: Optional[_CutResult],
    image_width: int,
    image_height: int,
    cfg: CropConfig,
    direction_order: List[Direction],
) -> bool:
    """ordered_priority模式比较器：按有效水印优先级依次比较。"""
    if current is None:
        return True

    full_removed_tie_eps = max(cfg.score_tie_eps, cfg.valid_full_removed_ratio_tie_eps)
    if candidate.valid_full_removed_ratio > current.valid_full_removed_ratio + full_removed_tie_eps:
        return True
    if candidate.valid_full_removed_ratio < current.valid_full_removed_ratio - full_removed_tie_eps:
        return False

    removed_tie_eps = max(cfg.score_tie_eps, cfg.valid_removed_ratio_tie_eps)
    if candidate.valid_removed_ratio > current.valid_removed_ratio + removed_tie_eps:
        return True
    if candidate.valid_removed_ratio < current.valid_removed_ratio - removed_tie_eps:
        return False

    area_tie_eps = max(1.0, image_width * image_height * cfg.cut_area_tie_ratio)
    c_area = _cut_area_pixels(candidate, image_width, image_height)
    b_area = _cut_area_pixels(current, image_width, image_height)
    if c_area < b_area - area_tie_eps:
        return True
    if c_area > b_area + area_tie_eps:
        return False

    c_steps = _step_count_from_cuts(candidate.cuts)
    b_steps = _step_count_from_cuts(current.cuts)
    if c_steps != b_steps:
        return c_steps < b_steps

    eps = cfg.score_tie_eps
    c_pixels = _total_cut_pixels(candidate.cuts, image_width, image_height)
    b_pixels = _total_cut_pixels(current.cuts, image_width, image_height)
    if c_pixels < b_pixels - eps:
        return True
    if c_pixels > b_pixels + eps:
        return False

    if candidate.score > current.score + eps:
        return True
    if candidate.score < current.score - eps:
        return False

    return _direction_signature(candidate.cuts, direction_order) < _direction_signature(current.cuts, direction_order)


def _is_better_score_result(
    candidate: _CutResult,
    current: Optional[_CutResult],
    image_width: int,
    image_height: int,
    cfg: CropConfig,
    direction_order: List[Direction],
) -> bool:
    """score_search模式比较器：按有效水印优先级依次比较。"""
    if current is None:
        return True

    full_removed_tie_eps = max(cfg.score_tie_eps, cfg.valid_full_removed_ratio_tie_eps)
    if candidate.valid_full_removed_ratio > current.valid_full_removed_ratio + full_removed_tie_eps:
        return True
    if candidate.valid_full_removed_ratio < current.valid_full_removed_ratio - full_removed_tie_eps:
        return False

    removed_tie_eps = max(cfg.score_tie_eps, cfg.valid_removed_ratio_tie_eps)
    if candidate.valid_removed_ratio > current.valid_removed_ratio + removed_tie_eps:
        return True
    if candidate.valid_removed_ratio < current.valid_removed_ratio - removed_tie_eps:
        return False

    area_tie_eps = max(1.0, image_width * image_height * cfg.cut_area_tie_ratio)
    c_area = _cut_area_pixels(candidate, image_width, image_height)
    b_area = _cut_area_pixels(current, image_width, image_height)
    if c_area < b_area - area_tie_eps:
        return True
    if c_area > b_area + area_tie_eps:
        return False

    c_steps = _step_count_from_cuts(candidate.cuts)
    b_steps = _step_count_from_cuts(current.cuts)
    if c_steps != b_steps:
        return c_steps < b_steps

    eps = cfg.score_tie_eps
    if candidate.score > current.score + eps:
        return True
    if candidate.score < current.score - eps:
        return False

    return _direction_signature(candidate.cuts, direction_order) < _direction_signature(current.cuts, direction_order)


def _step_count_from_cuts(cuts: Dict[str, float]) -> int:
    return sum(1 for value in cuts.values() if value > 0.0)


def _total_cut_pixels(cuts: Dict[str, float], image_width: int, image_height: int) -> float:
    return (
        cuts.get("left", 0.0) * image_width
        + cuts.get("right", 0.0) * image_width
        + cuts.get("top", 0.0) * image_height
        + cuts.get("bottom", 0.0) * image_height
    )


def _cut_area_pixels(result: _CutResult, image_width: int, image_height: int) -> float:
    """根据最终裁切矩形计算总裁切像素面积。"""
    image_area = float(max(image_width, 0) * max(image_height, 0))
    if image_area <= 0.0:
        return 0.0
    return _clamp01(result.content_loss) * image_area


def _direction_signature(cuts: Dict[str, float], direction_order: List[Direction]) -> Tuple[int, ...]:
    index = {d: i for i, d in enumerate(direction_order)}
    active = [d for d in direction_order if cuts.get(d, 0.0) > 0.0]
    return tuple(index[d] for d in active)


def _normalized_direction_order(cfg: CropConfig) -> List[Direction]:
    """规范化方向优先级，确保包含且仅包含四个方向。"""
    defaults: List[Direction] = ["bottom", "top", "left", "right"]
    order: List[Direction] = []

    for direction in list(cfg.crop_direction_order) + defaults:
        if direction in defaults and direction not in order:
            order.append(direction)

    return order


def crop_box_pixels_from_plan(plan: ImageCropPlan, image_width: int, image_height: int) -> Tuple[int, int, int, int]:
    """把归一化裁切结果转换为Pillow可用像素框(x0, y0, x1, y1)。"""
    top, left, bottom, right = plan.crop_rect_norm
    x0 = int(round(left * image_width))
    y0 = int(round(top * image_height))
    x1 = int(round(right * image_width))
    y1 = int(round(bottom * image_height))

    x0 = max(0, min(image_width - 1, x0))
    y0 = max(0, min(image_height - 1, y0))
    x1 = max(x0 + 1, min(image_width, x1))
    y1 = max(y0 + 1, min(image_height, y1))
    return x0, y0, x1, y1


def apply_crop_to_pil(image: "PilImage.Image", plan: ImageCropPlan) -> "PilImage.Image":
    """对PIL图像执行裁切（懒加载Pillow，避免模块硬依赖）。

    Args:
        image: PIL图像对象。
        plan: 单图裁切方案。

    Returns:
        裁切后的PIL图像（若plan.applied=False则原样返回）。
    """
    if not plan.applied:
        return image

    width, height = image.size
    x0, y0, x1, y1 = crop_box_pixels_from_plan(plan, width, height)
    return image.crop((x0, y0, x1, y1))


# ---------------------------------------------------------------------------
# 内部函数
# ---------------------------------------------------------------------------

def _image_aspect_ratio(width: int, height: int) -> float:
    """返回图像宽高比(w/h)。"""
    if width <= 0 or height <= 0:
        return 1.0
    return max(float(width) / max(float(height), EPS), EPS)


def _aspect_ratio_bucket_by_ratio(aspect_ratio: float, cfg: CropConfig) -> AspectBucket:
    """将宽高比数值归入三档：landscape / portrait / square。"""
    if aspect_ratio >= cfg.aspect_landscape_th:
        return "landscape"
    if aspect_ratio <= 1.0 / max(cfg.aspect_landscape_th, EPS):
        return "portrait"
    return "square"


def _horizontal_cross_orientation_compensation_factor(
    source_aspect_ratio: Optional[float],
    target_width: int,
    target_height: int,
    cfg: CropConfig,
) -> float:
    """计算横切跨横竖图比例补偿因子。"""
    if not cfg.enable_horizontal_cross_orientation_compensation:
        return 1.0
    if source_aspect_ratio is None or source_aspect_ratio <= EPS:
        return 1.0

    target_aspect_ratio = _image_aspect_ratio(target_width, target_height)
    source_bucket = _aspect_ratio_bucket_by_ratio(source_aspect_ratio, cfg)
    target_bucket = _aspect_ratio_bucket(width=target_width, height=target_height, cfg=cfg)
    if source_bucket == "square" or target_bucket == "square":
        return 1.0
    if source_bucket == target_bucket:
        return 1.0

    raw = target_aspect_ratio / max(source_aspect_ratio, EPS)
    factor = 1.0 + cfg.horizontal_cross_orientation_compensation_gain * (raw - 1.0)
    factor = _clamp(
        factor,
        cfg.horizontal_cross_orientation_min_factor,
        cfg.horizontal_cross_orientation_max_factor,
    )

    if source_bucket == "portrait" and target_bucket == "landscape":
        return max(1.0, factor)
    if source_bucket == "landscape" and target_bucket == "portrait":
        return min(1.0, factor)
    return 1.0


def _apply_aspect_compensation(
    bbox: BBoxNorm,
    source_aspect_ratio: float,
    target_width: int,
    target_height: int,
    cfg: CropConfig,
) -> Optional[BBoxNorm]:
    """动态补偿机制已禁用，保留原bbox。"""
    return bbox


def _expand_bbox_center(bbox: BBoxNorm, scale_x: float, scale_y: float) -> BBoxNorm:
    """以bbox中心按轴扩增。"""
    cx = 0.5 * (bbox.xmin + bbox.xmax)
    cy = 0.5 * (bbox.ymin + bbox.ymax)
    half_w = 0.5 * (bbox.xmax - bbox.xmin) * max(scale_x, 1.0)
    half_h = 0.5 * (bbox.ymax - bbox.ymin) * max(scale_y, 1.0)

    return BBoxNorm(
        ymin=_clamp01(cy - half_h),
        xmin=_clamp01(cx - half_w),
        ymax=_clamp01(cy + half_h),
        xmax=_clamp01(cx + half_w),
        score=bbox.score,
    )

def _aspect_ratio_bucket(width: int, height: int, cfg: CropConfig) -> AspectBucket:
    """将图像宽高比归入三档：landscape / portrait / square。

    Args:
        width: 图像宽度（像素）。
        height: 图像高度（像素）。
        cfg: 策略配置。

    Returns:
        宽高比档位字符串。
    """
    if height <= 0:
        return "square"
    ratio = width / height
    if ratio >= cfg.aspect_landscape_th:
        return "landscape"
    if ratio <= 1.0 / cfg.aspect_landscape_th:
        return "portrait"
    return "square"


def _bbox_weight(bbox: BBoxNorm, cfg: CropConfig) -> float:
    """计算单个bbox的聚合权重，统一公式避免重复。

    Args:
        bbox: 归一化bbox。
        cfg: 策略配置。

    Returns:
        权重值（>0）。
    """
    area = _bbox_area_norm(bbox)
    return (
        max(cfg.bbox_weight_score_floor, bbox.score)
        * (cfg.bbox_weight_area_base + cfg.bbox_weight_area_scale * math.sqrt(max(area, 0.0)))
    )


def _build_observation(
    width: int,
    height: int,
    bbox: BBoxNorm,
    sample_reliability: float,
    cfg: CropConfig,
) -> Optional[_AnchorObservation]:
    """把单个bbox转成锚点观测。"""
    if width <= 0 or height <= 0:
        return None

    scale = _canonical_scale(width, height, cfg)
    cw = width * scale
    ch = height * scale

    x1 = bbox.xmin * cw
    x2 = bbox.xmax * cw
    y1 = bbox.ymin * ch
    y2 = bbox.ymax * ch

    if x2 <= x1 or y2 <= y1:
        return None

    left_margin = x1
    right_margin = cw - x2
    top_margin = y1
    bottom_margin = ch - y2

    anchor_h_side: Literal["left", "right"] = "left" if left_margin <= right_margin else "right"
    anchor_v_side: Literal["top", "bottom"] = "top" if top_margin <= bottom_margin else "bottom"

    margin_h = left_margin if anchor_h_side == "left" else right_margin
    margin_v = top_margin if anchor_v_side == "top" else bottom_margin

    weight = _bbox_weight(bbox, cfg) * sample_reliability
    bucket = _aspect_ratio_bucket(width, height, cfg)
    source_aspect_ratio = _image_aspect_ratio(width, height)

    return _AnchorObservation(
        anchor_h_side=anchor_h_side,
        anchor_v_side=anchor_v_side,
        margin_h_px=margin_h,
        margin_v_px=margin_v,
        box_w_px=x2 - x1,
        box_h_px=y2 - y1,
        norm_bbox=bbox,
        weight=weight,
        reliability=sample_reliability,
        aspect_bucket=bucket,
        source_aspect_ratio=source_aspect_ratio,
    )


def _build_templates(observations: List[_AnchorObservation], cfg: CropConfig) -> Tuple[List[TemplateBox], float]:
    """按锚点 + 宽高比档位分组聚合模板框。

    P1修复：分组key包含宽高比档位，避免不同宽高比的图混合聚合。
    默认场景（无极端宽高比）所有图落入同一档，不影响结果。
    """
    # key = (anchor_h_side, anchor_v_side, aspect_bucket)
    groups: Dict[Tuple[str, str, str], List[_AnchorObservation]] = {}
    total_weight = 0.0
    for obs in observations:
        key = (obs.anchor_h_side, obs.anchor_v_side, obs.aspect_bucket)
        groups.setdefault(key, []).append(obs)
        total_weight += obs.weight

    if not groups or total_weight <= EPS:
        return [], 0.0

    weighted_groups = []
    for key, items in groups.items():
        group_weight = sum(x.weight for x in items)
        weighted_groups.append((key, items, group_weight))

    weighted_groups.sort(key=lambda x: x[2], reverse=True)
    top_weight = weighted_groups[0][2]

    templates: List[TemplateBox] = []
    used_weight = 0.0
    for key, items, group_weight in weighted_groups:
        if len(templates) >= cfg.max_template_boxes:
            break
        if group_weight < top_weight * cfg.min_group_weight_ratio:
            continue

        weights = [x.weight for x in items]

        margin_h = _weighted_median([x.margin_h_px for x in items], weights)
        margin_v = _weighted_median([x.margin_v_px for x in items], weights)
        box_w = _weighted_median([x.box_w_px for x in items], weights)
        box_h = _weighted_median([x.box_h_px for x in items], weights)

        fallback = BBoxNorm(
            ymin=_weighted_median([x.norm_bbox.ymin for x in items], weights),
            xmin=_weighted_median([x.norm_bbox.xmin for x in items], weights),
            ymax=_weighted_median([x.norm_bbox.ymax for x in items], weights),
            xmax=_weighted_median([x.norm_bbox.xmax for x in items], weights),
            score=min(1.0, group_weight / max(total_weight, EPS)),
        )

        rel = _weighted_mean([x.reliability for x in items], weights)
        source_ratio = _weighted_mean([x.source_aspect_ratio for x in items], weights)
        anchor_h_side: Literal["left", "right"] = key[0]  # type: ignore[assignment]
        anchor_v_side: Literal["top", "bottom"] = key[1]  # type: ignore[assignment]
        bucket: AspectBucket = key[2]  # type: ignore[assignment]

        template = TemplateBox(
            anchor_h_side=anchor_h_side,
            anchor_v_side=anchor_v_side,
            margin_h_px=margin_h,
            margin_v_px=margin_v,
            box_w_px=max(box_w, 1.0),
            box_h_px=max(box_h, 1.0),
            fallback_bbox_norm=fallback,
            weight=min(1.0, group_weight / max(total_weight, EPS)),
            reliability=_clamp01(rel),
            aspect_bucket=bucket,
            source_aspect_ratio=max(source_ratio, EPS),
        )
        templates.append(template)
        used_weight += group_weight

    consistency = _clamp01(used_weight / max(total_weight, EPS))
    return templates, consistency


def _evaluate_cuts(
    cuts: Dict[str, float],
    bboxes: List[BBoxNorm],
    image_width: int,
    image_height: int,
    keep: KeepBoxNorm,
    cfg: CropConfig,
) -> _CutResult:
    """评估某组裁切量的得分，返回类型安全的 _CutResult。"""
    rect = _rect_from_cuts(cuts)
    top, left, bottom, right = rect

    invalid = _CutResult(valid=False, score=-1.0, cuts=cuts, rect=rect)

    if not (0.0 <= top < bottom <= 1.0 and 0.0 <= left < right <= 1.0):
        return invalid

    if left > keep.xmin + EPS or top > keep.ymin + EPS or right < keep.xmax - EPS or bottom < keep.ymax - EPS:
        return invalid

    out_w = (right - left) * image_width
    out_h = (bottom - top) * image_height
    if out_w < cfg.min_output_width or out_h < cfg.min_output_height:
        return invalid

    active_dirs = [d for d, v in cuts.items() if v > 0.0]
    total_weight = 0.0
    removed_sum = 0.0
    full_removed_sum = 0.0
    valid_total_weight = 0.0
    valid_removed_sum = 0.0
    valid_full_removed_sum = 0.0
    prior_sum = 0.0
    hard_non_croppable = _hard_non_croppable_rect(image_width, image_height, keep, cfg)

    for bbox in bboxes:
        weight = _bbox_weight(bbox, cfg)
        total_weight += weight
        is_valid_bbox = _is_valid_target_bbox(bbox, hard_non_croppable, cfg)

        removed = _removed_ratio(bbox, rect)
        removed_sum += weight * removed
        if removed >= 1.0 - 1e-6:
            full_removed_sum += weight

        if is_valid_bbox:
            valid_total_weight += weight
            valid_removed_sum += weight * removed
            if removed >= 1.0 - 1e-6:
                valid_full_removed_sum += weight

        if active_dirs:
            orientation = _orientation_for_bbox(bbox, image_width, image_height, cfg.orientation_ratio_th)
            prior_i = 0.0
            for direction in active_dirs:
                close = _edge_closeness(bbox, cast(Direction, direction), cfg.edge_band_norm)
                if direction in ("top", "bottom"):
                    orient_match = (
                        cfg.prior_orient_match if orientation == "horizontal"
                        else (cfg.prior_orient_mismatch if orientation == "vertical" else 0.0)
                    )
                else:
                    orient_match = (
                        cfg.prior_orient_match if orientation == "vertical"
                        else (cfg.prior_orient_mismatch if orientation == "horizontal" else 0.0)
                    )
                prior_i += cfg.prior_edge_w * close + cfg.prior_orient_w * orient_match
            prior_i /= len(active_dirs)
            prior_sum += weight * prior_i

    if total_weight <= EPS:
        return invalid

    removed_ratio = removed_sum / total_weight
    full_removed_ratio = full_removed_sum / total_weight
    valid_removed_ratio = 0.0
    valid_full_removed_ratio = 0.0
    if valid_total_weight > EPS:
        valid_removed_ratio = valid_removed_sum / valid_total_weight
        valid_full_removed_ratio = valid_full_removed_sum / valid_total_weight
    prior_ratio = prior_sum / total_weight
    content_loss = 1.0 - (right - left) * (bottom - top)
    step_count = len(active_dirs)

    score = (
        cfg.removal_weight * removed_ratio
        + cfg.full_remove_bonus * full_removed_ratio
        + cfg.prior_weight * prior_ratio
        - cfg.content_weight * content_loss
        - cfg.step_penalty * max(0, step_count - 1)
    )

    return _CutResult(
        valid=True,
        score=score,
        cuts=cuts,
        rect=rect,
        removed_ratio=removed_ratio,
        valid_target_weight=valid_total_weight,
        valid_removed_ratio=valid_removed_ratio,
        valid_full_removed_ratio=valid_full_removed_ratio,
        content_loss=content_loss,
    )


def _candidate_cuts(direction: str, bboxes: List[BBoxNorm], keep: KeepBoxNorm, cfg: CropConfig) -> List[float]:
    """生成某方向候选裁切量。"""
    max_keep = _max_cut_by_keep(direction, keep)
    cmax = min(max_keep, cfg.max_cut_ratio, _direction_cut_cap(direction, cfg))
    if cmax <= 0:
        return [0.0]

    values = [0.0, cmax]
    if cfg.min_cut_ratio <= cmax:
        values.append(cfg.min_cut_ratio)

    for bbox in bboxes:
        required = _required_cut_to_remove(bbox, direction, cfg.safe_margin_norm)
        values.append(_clamp(required, 0.0, cmax))

    uniq = sorted(set(round(v, 6) for v in values if 0.0 <= v <= cmax + EPS))
    return uniq


def _required_cut_to_remove(bbox: BBoxNorm, direction: str, margin: float) -> float:
    if direction == "top":
        return bbox.ymax + margin
    if direction == "bottom":
        return 1.0 - bbox.ymin + margin
    if direction == "left":
        return bbox.xmax + margin
    if direction == "right":
        return 1.0 - bbox.xmin + margin
    return 0.0


def _max_cut_by_keep(direction: str, keep: KeepBoxNorm) -> float:
    if direction == "left":
        return max(0.0, keep.xmin)
    if direction == "right":
        return max(0.0, 1.0 - keep.xmax)
    if direction == "top":
        return max(0.0, keep.ymin)
    if direction == "bottom":
        return max(0.0, 1.0 - keep.ymax)
    return 0.0


def _direction_cut_cap(direction: str, cfg: CropConfig) -> float:
    """方向裁切上限（用于业务阈值限制）。"""
    if direction == "top":
        return max(0.0, cfg.max_cut_top_ratio)
    if direction == "bottom":
        return max(0.0, cfg.max_cut_bottom_ratio)
    if direction == "left":
        return max(0.0, cfg.max_cut_left_ratio)
    if direction == "right":
        return max(0.0, cfg.max_cut_right_ratio)
    return 0.0


def _rect_from_cuts(cuts: Dict[str, float]) -> Tuple[float, float, float, float]:
    top = _clamp01(cuts.get("top", 0.0))
    left = _clamp01(cuts.get("left", 0.0))
    bottom = 1.0 - _clamp01(cuts.get("bottom", 0.0))
    right = 1.0 - _clamp01(cuts.get("right", 0.0))
    return top, left, bottom, right


def _is_rect_valid_for_output(
    rect: Tuple[float, float, float, float],
    image_width: int,
    image_height: int,
    keep: KeepBoxNorm,
    cfg: CropConfig,
) -> bool:
    """验证裁切矩形是否满足keep_box与输出尺寸约束。"""
    top, left, bottom, right = rect
    if not (0.0 <= top < bottom <= 1.0 and 0.0 <= left < right <= 1.0):
        return False

    if left > keep.xmin + EPS or top > keep.ymin + EPS or right < keep.xmax - EPS or bottom < keep.ymax - EPS:
        return False

    out_w = (right - left) * image_width
    out_h = (bottom - top) * image_height
    if out_w < cfg.min_output_width or out_h < cfg.min_output_height:
        return False

    return True


def _hard_non_croppable_rect(
    image_width: int,
    image_height: int,
    keep: KeepBoxNorm,
    cfg: CropConfig,
) -> Tuple[float, float, float, float]:
    """计算硬约束下不可裁区域（超阈值圈核心区）。"""
    width_budget = max(0.0, 1.0 - float(cfg.min_output_width) / max(float(image_width), EPS))
    height_budget = max(0.0, 1.0 - float(cfg.min_output_height) / max(float(image_height), EPS))

    top_cap = min(_max_cut_by_keep("top", keep), cfg.max_cut_ratio, _direction_cut_cap("top", cfg), height_budget)
    bottom_cap = min(_max_cut_by_keep("bottom", keep), cfg.max_cut_ratio, _direction_cut_cap("bottom", cfg), height_budget)
    left_cap = min(_max_cut_by_keep("left", keep), cfg.max_cut_ratio, _direction_cut_cap("left", cfg), width_budget)
    right_cap = min(_max_cut_by_keep("right", keep), cfg.max_cut_ratio, _direction_cut_cap("right", cfg), width_budget)

    top = _clamp01(top_cap)
    left = _clamp01(left_cap)
    bottom = 1.0 - _clamp01(bottom_cap)
    right = 1.0 - _clamp01(right_cap)

    if bottom <= top + EPS or right <= left + EPS:
        return 0.0, 0.0, 0.0, 0.0
    return top, left, bottom, right


def _is_valid_target_bbox(
    bbox: BBoxNorm,
    hard_non_croppable_rect: Tuple[float, float, float, float],
    cfg: CropConfig,
) -> bool:
    """判断bbox是否为有效水印。"""
    bbox_area = _bbox_area_norm(bbox)
    if bbox_area <= EPS:
        return False

    overlap = _bbox_overlap_area_with_rect(bbox, hard_non_croppable_rect)
    overlap_ratio = overlap / bbox_area
    return overlap_ratio <= cfg.invalid_hard_zone_overlap_ratio + cfg.invalid_hard_zone_overlap_eps


def _bbox_overlap_area_with_rect(bbox: BBoxNorm, rect: Tuple[float, float, float, float]) -> float:
    """计算bbox与任意矩形的重叠面积。"""
    top, left, bottom, right = rect
    if bottom <= top or right <= left:
        return 0.0

    ixmin = max(bbox.xmin, left)
    iymin = max(bbox.ymin, top)
    ixmax = min(bbox.xmax, right)
    iymax = min(bbox.ymax, bottom)
    if ixmax <= ixmin or iymax <= iymin:
        return 0.0
    return (ixmax - ixmin) * (iymax - iymin)


def _removed_ratio(bbox: BBoxNorm, rect: Tuple[float, float, float, float]) -> float:
    """计算bbox被裁掉面积占比。"""
    top, left, bottom, right = rect
    area = _bbox_area_norm(bbox)
    if area <= EPS:
        return 0.0

    ixmin = max(bbox.xmin, left)
    iymin = max(bbox.ymin, top)
    ixmax = min(bbox.xmax, right)
    iymax = min(bbox.ymax, bottom)
    if ixmax <= ixmin or iymax <= iymin:
        inter = 0.0
    else:
        inter = (ixmax - ixmin) * (iymax - iymin)
    keep_ratio = inter / area
    return _clamp01(1.0 - keep_ratio)


def _edge_closeness(bbox: BBoxNorm, direction: Direction, edge_band: float) -> float:
    """边缘亲近度，范围[0,1]。"""
    if direction == "top":
        dist = bbox.ymin
    elif direction == "bottom":
        dist = 1.0 - bbox.ymax
    elif direction == "left":
        dist = bbox.xmin
    else:
        dist = 1.0 - bbox.xmax
    return _clamp01(1.0 - dist / max(edge_band, EPS))


def _orientation_for_bbox(bbox: BBoxNorm, width: int, height: int, ratio_th: float) -> Orientation:
    """用像素尺度判断bbox方向，避免宽高比误导。"""
    w_px = (bbox.xmax - bbox.xmin) * width
    h_px = (bbox.ymax - bbox.ymin) * height
    ratio = w_px / max(h_px, EPS)
    if ratio >= ratio_th:
        return "horizontal"
    if ratio <= 1.0 / max(ratio_th, EPS):
        return "vertical"
    return "uncertain"


def _sample_path_reliability(width: int, height: int, cfg: CropConfig) -> float:
    """估计样本是否可信地符合1536链路。"""
    max_dim = max(width, height)
    if (
        abs(width - cfg.canonical_long_edge) <= cfg.edge_1536_tolerance
        or abs(height - cfg.canonical_long_edge) <= cfg.edge_1536_tolerance
    ):
        return 1.0
    if max_dim < cfg.canonical_long_edge:
        return 0.55
    return 0.75


def _compute_canonical_weight(width: int, height: int, template_reliability: float, cfg: CropConfig) -> float:
    edge_rel = _sample_path_reliability(width, height, cfg)
    weight = cfg.canonical_projection_weight * edge_rel * _clamp01(template_reliability)
    return _clamp(weight, cfg.min_canonical_weight, cfg.max_canonical_weight)


def _canonical_scale(width: int, height: int, cfg: CropConfig) -> float:
    return float(cfg.canonical_long_edge) / max(float(max(width, height)), EPS)


def _weighted_median(values: List[float], weights: List[float]) -> float:
    if not values:
        return 0.0
    pairs = sorted(zip(values, weights), key=lambda x: x[0])
    total = sum(max(0.0, w) for _, w in pairs)
    if total <= EPS:
        return pairs[len(pairs) // 2][0]
    acc = 0.0
    for value, weight in pairs:
        acc += max(0.0, weight)
        if acc >= total * 0.5:
            return value
    return pairs[-1][0]


def _weighted_mean(values: List[float], weights: List[float]) -> float:
    if not values:
        return 0.0
    total_weight = sum(max(0.0, w) for w in weights)
    if total_weight <= EPS:
        return sum(values) / len(values)
    acc = 0.0
    for value, weight in zip(values, weights):
        acc += value * max(0.0, weight)
    return acc / total_weight


def _sanitize_bbox(bbox: BBoxNorm) -> Optional[BBoxNorm]:
    ymin = _clamp01(bbox.ymin)
    xmin = _clamp01(bbox.xmin)
    ymax = _clamp01(bbox.ymax)
    xmax = _clamp01(bbox.xmax)
    if ymax <= ymin or xmax <= xmin:
        return None
    score = max(0.0, bbox.score)
    return BBoxNorm(ymin=ymin, xmin=xmin, ymax=ymax, xmax=xmax, score=score)


def _sanitize_keep_box(keep: KeepBoxNorm) -> KeepBoxNorm:
    ymin = _clamp01(keep.ymin)
    xmin = _clamp01(keep.xmin)
    ymax = _clamp01(keep.ymax)
    xmax = _clamp01(keep.xmax)
    if ymax <= ymin or xmax <= xmin:
        return KeepBoxNorm(ymin=0.0, xmin=0.0, ymax=1.0, xmax=1.0)
    return KeepBoxNorm(ymin=ymin, xmin=xmin, ymax=ymax, xmax=xmax)


def _resolve_keep_box(keep: KeepBoxNorm, cfg: CropConfig) -> KeepBoxNorm:
    """按配置解析最终keep_box。

    当输入keep_box为全图且启用auto_keep_box_from_caps时，
    自动按方向阈值换算出可裁切边界：
    top=6%, bottom=8%, left=8%, right=8%。
    """
    if cfg.auto_keep_box_from_caps and _is_full_keep_box(keep):
        return _keep_box_from_direction_caps(cfg)
    return keep


def _is_full_keep_box(keep: KeepBoxNorm) -> bool:
    return (
        abs(keep.ymin - 0.0) <= EPS
        and abs(keep.xmin - 0.0) <= EPS
        and abs(keep.ymax - 1.0) <= EPS
        and abs(keep.xmax - 1.0) <= EPS
    )


def _keep_box_from_direction_caps(cfg: CropConfig) -> KeepBoxNorm:
    top = _clamp01(max(0.0, cfg.max_cut_top_ratio))
    left = _clamp01(max(0.0, cfg.max_cut_left_ratio))
    bottom = 1.0 - _clamp01(max(0.0, cfg.max_cut_bottom_ratio))
    right = 1.0 - _clamp01(max(0.0, cfg.max_cut_right_ratio))

    if bottom <= top + EPS or right <= left + EPS:
        return KeepBoxNorm(ymin=0.0, xmin=0.0, ymax=1.0, xmax=1.0)

    return KeepBoxNorm(ymin=top, xmin=left, ymax=bottom, xmax=right)


def _bbox_area_norm(bbox: BBoxNorm) -> float:
    return max(0.0, bbox.xmax - bbox.xmin) * max(0.0, bbox.ymax - bbox.ymin)


def _no_crop_plan(image_id: str, reason: str, predicted: Optional[List[BBoxNorm]] = None) -> ImageCropPlan:
    return ImageCropPlan(
        image_id=image_id,
        applied=False,
        plan_type="none",
        steps=[],
        crop_rect_norm=(0.0, 0.0, 1.0, 1.0),
        score=0.0,
        confidence="low",
        reason=reason,
        predicted_bboxes=predicted or [],
    )


def _confidence_from_value(value: float, cap_high: bool = True) -> Literal["low", "medium", "high"]:
    """把0~1数值转置信度档。

    Args:
        value: 置信度数值。
        cap_high: 若为False，置信度上限为medium（用于单样本场景，P5修复）。

    Returns:
        置信度字符串。
    """
    if value >= 0.75:
        return "high" if cap_high else "medium"
    if value >= 0.50:
        return "medium"
    return "low"


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _clamp01(value: float) -> float:
    return _clamp(value, 0.0, 1.0)


__all__ = [
    "BBoxNorm",
    "KeepBoxNorm",
    "SampleDetection",
    "ImageMeta",
    "TemplateBox",
    "CropStep",
    "ImageCropPlan",
    "PostPolicy",
    "CropConfig",
    "infer_post_policy",
    "project_bbox_to_image",
    "decide_crop_for_image",
    "crop_box_pixels_from_plan",
    "apply_crop_to_pil",
]
