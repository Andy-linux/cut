# 水印裁切模块初版计划

## 1. 目标

在 `cut/` 下先落地一版可用的 post 级裁切策略模块：

- 每个 post 只用 1~2 张抽检图的水印 bbox 推断整组图策略。
- 结合 1536 规范像素空间进行补偿，避免宽高比误导。
- 输出每张图的裁切方案（none / single / two_stage）。
- 强约束：最终裁切结果必须覆盖 `keep_box`（最小保留框）。

## 2. 初版范围（MVP）

已实现（`cut/wm_crop_policy.py`）：

1. 数据结构
   - `BBoxNorm`, `KeepBoxNorm`, `SampleDetection`, `ImageMeta`
   - `TemplateBox`, `PostPolicy`, `ImageCropPlan`, `CropStep`, `CropConfig`

2. post 级策略推断
   - `infer_post_policy(samples, all_images_meta, keep_box, cfg, post_id)`
   - 样本 bbox 清洗 + 质量过滤
   - 按锚点分组（left/right + top/bottom）构建模板
   - 生成 post 可靠度和置信度

3. 跨图投影补偿
   - `project_bbox_to_image(template, width, height, cfg)`
   - 先用 1536 规范像素空间投影
   - 再与归一化 fallback bbox 融合（动态权重）

4. 单图裁切决策
   - `decide_crop_for_image(predicted_bboxes, image_width, image_height, keep_box, cfg, image_id)`
   - 支持 `top/bottom/left/right` 与 `two_stage`
   - 评分平衡：去水印收益 / 内容损失 / 边缘与方向先验
   - `keep_box`、最小输出尺寸、最大裁切比例等硬约束

5. 执行辅助
   - `crop_box_pixels_from_plan(plan, width, height)`
   - `apply_crop_to_pil(image, plan)`

## 3. 核心策略说明

### 3.1 为什么是“1536像素主导 + 归一化兜底”

- 只用归一化会被图像宽高比影响，跨图迁移误差大。
- 水印往往更接近“固定像素边距”模式，像素空间更稳。
- 当样本不满足 1536 链路时，保留归一化兜底防止过拟合。

### 3.2 多水印融合

- 每个 bbox 转为锚点观测（靠哪条边、边距、尺寸）。
- 按锚点组合聚类，取主簇（最多保留 `max_template_boxes` 个模板）。
- 用加权中位数聚合边距与尺寸，降低极端样本影响。

### 3.3 裁切决策

- 先评估 single（四方向），再评估 two_stage（先横后竖全组合）。
- 评分项：
  - 去除率（主项）
  - 完全移除奖励
  - 边缘亲近度 + 方向一致性先验
  - 内容损失惩罚
  - 多步骤惩罚
- two_stage 需超过 single 一定阈值（`two_stage_improve_margin`）才采用。

## 4. 默认参数（初版）

- `canonical_long_edge=1536`
- `max_template_boxes=2`
- `min_group_weight_ratio=0.35`
- `min_cut_ratio=0.01`, `max_cut_ratio=0.30`
- `safe_margin_norm=0.002`
- `orientation_ratio_th=1.35`, `edge_band_norm=0.20`
- `removal_weight=0.68`, `content_weight=0.24`, `prior_weight=0.12`
- `full_remove_bonus=0.12`, `step_penalty=0.04`
- `two_stage_improve_margin=0.03`
- `min_output_width=320`, `min_output_height=320`

## 5. 接入 `wds_r2_pipeline.py` 建议

建议先做最小侵入接入：

1. 在 `process_one_image_with_meta` 中：
   - `Image.open` + `exif_transpose` + 去 alpha 后，调用策略模块得到裁切方案。
   - 先裁切，再执行已有 resize / WebP 编码。

2. 在 `_retry_single_upload` 路径复用同一策略函数，保证重试一致性。

3. manifest 建议新增字段：
   - `crop_applied`, `crop_plan_type`, `crop_steps`, `crop_rect_norm`
   - `crop_score`, `crop_confidence`
   - `predicted_bbox_count`

## 6. 下一步迭代建议

1. 把评分权重和阈值参数化到 CLI。
2. 加一组离线回放脚本，对 100~500 个 post 统计：
   - 去水印成功率
   - 过裁率
   - 平均保留面积
3. 对低置信度策略增加自动回退（轻裁或不裁 + 标记复核）。
