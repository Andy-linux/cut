# Split1 裁切图片交付结果

> **已被修正版替代。** 本文记录的是旧的“只交付 702,369 个路由完整
> post”口径，因此主表为 12,701,997 张。正式交付现已改为“当前实际
> split1 中所有有 cut 完成记录的图片”，包含 169 个部分 post 中已有旧
> manifest 记录的 3,315 张，最终为 12,705,312 张、702,538 个 post。
> 修正结果见
> `docs/plans/2026-07-20-split1-cut-record-delivery-correction-result.md`；
> 本文所述旧包已归档到
> `F:\mikomiko\2.5数据标注\输入名单\pornpics\_archive\split1_20260720_pre_cut_record_scope_20260720T2118`。

完成时间：2026-07-20。

## 交付路径

`F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720`

用户主文件：

`pornpics_split1_cut_complete_images_20260720.parquet`

交付根目录只有这一个 Parquet。README、schema、validation、manifest、
两份样本和 DuckDB 打开脚本位于同一目录；478 个不完整 post 的审计明细位于
`_internal_audit`。

## 主表结果

- 行数：12,701,997
- post：702,369
- 唯一 `(post_id,image_index)`：12,701,997
- 唯一 `url`：12,701,997
- 文件大小：93,929,555 bytes
- SHA-256：
  `cb87c47ef4c745f7e6f54608ba12f6292f0a132b6597b4bcb4b37d0e887b39d0`
- schema：
  `post_id, image_name, image_index, url, category, post_tag`
- 空 post/image_name/url：0
- 空 category/post_tag list：0
- 非规范 cut URL：0
- inventory 预期集合缺失/多出：0 / 0
- 缺完成证据：0
- category/tag 与 inventory 聚合不一致：0
- `image_name` 从 actual R2 name 补齐：9
- 合成 image name fallback：0

URL 固定为：

`https://5f3daefd60c515dd15faad05ec4d729d.r2.cloudflarestorage.com/pornpics-cropped-v1/cut/{post_id}/{image_index}.webp`

本次没有重新 HTTP 探测 2,700 万源 URL；使用已验证 inventory 路由和生产完成
证据做集合核验。

## 完成证据

- split1 新 uploaded state：9,107,746
- split1 命中的 active completed manifest：3,597,566
- 两者 identity 交集：0
- 合并完成证据：12,705,312
- 主表 12,701,997 个 identity 全部命中完成证据

active completed manifest 仍严格为：

- 全量行数：7,234,690
- SHA-256：
  `494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208`

## 隔离审计

- 不完整 post：478
- 相关 image identity：9,795
- 旧 manifest 已完成：3,315
- 实际缺 HTTP 200 source：489
- 因整 post fail-closed 同步阻断的有效 source sibling：5,991
- 本轮新 state：0
- 未确认 cut 对象合计：6,480

主表没有为这 6,480 个对象构造伪完成 URL。

## 独立复核

最终目录重新打开后执行了独立校验：

- Parquet metadata 与 DuckDB 全表统计一致
- schema 名称和类型一致
- 13 个 manifest 文件全部存在
- manifest 未漏列额外文件
- 13 个文件大小和 SHA-256 全部一致
- 目录递归检查只有一个 `.parquet`
- `VALIDATION.json` 状态为 `passed`

构建工作区保留了压缩后的 9,107,746 行 uploaded-state 证据 Parquet，行数及
SHA-256 与其 manifest 一致；生产 state、success、failed、crop 日志没有被修改。
