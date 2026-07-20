# Split1 cut-record 交付口径修正结果

> **公开 URL 已再次修正。** 本文最初生成的主表 identity 和 cut-record
> 口径正确，但 `url` 曾使用 R2 S3 API 地址。正式目录现已改为
> `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{image_index}.webp`；
> 详细结果见
> `docs/plans/2026-07-20-split1-public-cdn-url-correction-result.md`。

完成时间：2026-07-20。

## 结论

正式交付目录已按“当前实际 split1 中所有有 cut 完成记录的图片”重新生成：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720`

唯一用户主文件为：

`pornpics_split1_cut_record_images_20260720.parquet`

主表包含：

- 12,705,312 张图片；
- 702,538 个 post；
- 唯一 `(post_id,image_index)`：12,705,312；
- 唯一 cut URL：12,705,312；
- 文件大小：92,268,485 bytes；
- SHA-256：
  `ab825cb1bf9419767b11111c363225d1cd58cc7effb46ebad1c7f53a517025f0`。

字段固定为：

`post_id, image_name, image_index, url, category, post_tag`

其中 `url` 是新桶的公开 CDN 地址，固定为
`https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{image_index}.webp`。
主表没有空 category、空 post_tag、重复 identity、重复 URL 或非规范 cut URL。

## 三层统计口径

### 1. 第一批来源封面层

来源文件：

`F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_category_tag_cover_dataset_20260712\第一批结果整合\pornpics_category_tag_cover_first_batch_hits_20260716.parquet`

- 来源封面：1,740,713 张；
- 来源 post：715,293 个；
- 属于当前实际 split1 的来源封面：1,713,975 张；
- 来源中有 12,446 个 post 没有进入本轮实际 split1。

这解释了“约 174 万”的含义：它是筛选阶段的封面行数，不是 post 全图交付
张数，不能与 1,270 万张全图主表直接比较。

### 2. 当前实际 split1 全图层

- 输入 post：702,847 个；
- inventory 图片 identity：12,711,792 个；
- 路由完整 post：702,369 个，共 12,701,997 张；
- 路由不完整 post：478 个，共 9,795 张。

### 3. cut 完成记录交付层

- 有 cut 完成记录：12,705,312 张、702,538 个 post；
- 其中路由完整 post：702,369 个；
- 另外 169 个部分 post 有 3,315 张旧 manifest 完成记录，已纳入主表；
- 其余 6,480 张没有 cut 完成记录，继续留在内部审计，不生成伪完成 URL。

集合恒等式：

`12,711,792 = 12,705,312（有 cut 记录） + 6,480（无 cut 记录）`

## 完成证据

- split1 本轮 uploaded state：9,107,746；
- split1 命中的 active completed manifest：3,597,566；
- 两者 identity 交集：0；
- 合并 cut 完成证据：12,705,312；
- 主表缺完成证据：0。

active completed manifest 保持不变：

- 全量行数：7,234,690；
- SHA-256：
  `494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208`。

本次没有重新 HTTP 探测 2,700 万源 URL，也没有改变生产输入、裁切规则、
R2 桶、key 规则或 completed manifest。

## 旧包处理

旧的“只交付完整 post”包没有删除，已整体归档：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\_archive\split1_20260720_pre_cut_record_scope_20260720T2118`

旧主表为 12,701,997 张；新主表相对旧表只增加 3,315 张，不减少任何旧
identity。增加项全部来自上述 169 个部分 post 的既有 cut manifest 记录。

## 独立复核

正式目录切换后重新打开并校验：

- Parquet metadata 行数：12,705,312；
- DuckDB 全表统计：12,705,312 行、702,538 个 post；
- identity 与 URL 均全表唯一；
- category/post_tag 空 list：0 / 0；
- 内部审计标记纳入 3,315、排除 6,480；
- manifest 列出的 13 个文件全部存在；
- 13 个文件大小和 SHA-256 全部一致；
- manifest 没有漏列额外文件；
- 交付根目录及子目录合计只有一个 `.parquet`。

代码验证使用完整 pytest、Ruff、Python 语法编译和 `git diff --check`。
