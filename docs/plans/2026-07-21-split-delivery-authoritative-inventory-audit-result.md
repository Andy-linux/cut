# PornPics split1/2/3 交付版对唯一主表复审结果

日期：2026-07-21

## 结论

本次不沿用三份交付包原有的 `VALIDATION.json` 作为结论，而是从唯一主表、
原始三批输入、共享逐图路由、12 个节点回收归档、active completed manifest
重新构造真值，再对当前 split1/2/3 目录和 7z 做双向差集。

发现两项真实问题：

1. **标签展示语义不符合交付文档。** 三个构建器都从
   `post_labels.parquet.normalized_label` 聚合 `category/post_tag`，因此值被统一为
   `lower(trim(label_value))`；但 README/SCHEMA 写的是“原生 metadata”。标签集合
   没有少值或多值，但展示大小写被改变。受影响 1,531,204 个 post、
   27,017,638 行图片。
2. **split1 的 7z 不是 manifest 自洽包。** 包内 `MANIFEST.json` 声明管理
   13 个文件，但 7z 缺少 4 个 `_internal_audit` 附件。主 Parquet、README、
   样例等 9 个受管文件均在包内且哈希正确；split2、split3 的 7z 不存在此问题。

另有一项低风险元数据不一致：split1 的 `MANIFEST.json.context` 没有显式
`public_base_url`，split2/3 有；split1 README、SCHEMA、样例和主 Parquet 中的 URL
仍然正确。

除上述问题外，没有发现第二组数据身份问题：错图、漏掉已有完成证据的图、
跨 split 串批、image index 重编、image name 错配、旧错误 CDN host 残留、
完成 key 错配均为 0。

## 权威输入锁定

唯一主表目录：

`F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_full_metadata_inventory_20260715`

本次实际读取的四个核心文件均重新计算 SHA-256，并与该目录自带
`MANIFEST.json` 一致：

| 文件 | 行数 | 大小/哈希 |
|---|---:|---|
| `posts.parquet` | 1,564,312 | 一致 |
| `images.parquet` | 27,606,303 | 一致 |
| `post_labels.parquet` | 30,968,406 | 一致 |
| `image_actual_r2_url.parquet` | 27,606,303 | 一致 |

共享生产路由
`input/pornpics_post_image_routes_20260715.parquet` 的 SHA-256 仍为
`23ba836ad28504d261788a3c4b39aed712b3d42fe559e2eea549b0dade5a835e`。
它与唯一主表 `image_actual_r2_url.parquet` 的 27,606,303 个 identity 双向差集
为 0，图片名、实际 URL、location、状态、有效标记和 HTTP 状态逐字段差异为 0。

## 三批边界

| split | 输入 post | 主表图片 | 交付 post | 交付图片 | 未交付图片 |
|---|---:|---:|---:|---:|---:|
| split1 | 702,847 | 12,711,792 | 702,538 | 12,705,312 | 6,480 |
| split2 | 319,936 | 5,510,292 | 319,871 | 5,509,014 | 1,278 |
| split3 | 509,917 | 8,825,645 | 509,895 | 8,825,193 | 452 |
| 合计 | 1,532,700 | 27,047,729 | — | 27,039,519 | 8,210 |

三批原始 `post_ids.txt`、`post_metadata.parquet`、`watermark_detection.csv` 的 post
集合和生产四节点分片并集逐批完全一致。输入 post 不在唯一主表、无效 post ID、
批内重复和批间重叠均为 0。

`post_metadata.downloaded_count` 与唯一主表 canonical image count 不一致为 0。
三批有 2,708 个 post 的上游 declared image count 与 canonical count 不一致，
这是唯一主表已披露的来源层警告；交付始终采用 canonical identity，因此不导致漏图。

## 完成证据独立重建

没有直接信任构建阶段生成的 uploaded-state evidence Parquet。本次重新读取 12 个
`*_complete.tar.zst` 中的原始 `uploaded_state.jsonl`：

- 12 个归档 SHA 全部匹配各自 manifest；
- 原始 uploaded state 共 19,914,023 行；
- 与三个派生 evidence Parquet 逐节点双向差集为 0；
- 重复 identity、错误 bucket、错误 `cut/{post_id}/{image_index}.webp` key 均为 0。

active completed manifest 重新计算结果：7,234,690 行，identity/key 均唯一，
错误 key 为 0，SHA-256 为：

`494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208`

进入当前三批交付的完成证据为：

| split | active manifest | 本轮 uploaded state | 证据重叠 | 交付并集 |
|---|---:|---:|---:|---:|
| split1 | 3,597,566 | 9,107,746 | 0 | 12,705,312 |
| split2 | 0 | 5,509,014 | 0 | 5,509,014 |
| split3 | 3,527,930 | 5,297,263 | 0 | 8,825,193 |

交付缺完成证据和完成证据未进入交付，两侧差集均为 0。

## 8,210 张未交付图片的解释

三批共有 602 个 post 至少一张源图没有最终 HTTP 200 路由，共涉及 12,164 张图；
其中真正缺 HTTP 200 源 URL 的是 622 张。

| split | 路由不完整 post | 这些 post 全部图片 | 已有旧 cut、保留交付 | 未交付 | 未交付中缺源 URL | 未交付中源 URL 有效 |
|---|---:|---:|---:|---:|---:|---:|
| split1 | 478 | 9,795 | 3,315 | 6,480 | 489 | 5,991 |
| split2 | 65 | 1,278 | 0 | 1,278 | 65 | 1,213 |
| split3 | 59 | 1,091 | 639 | 452 | 68 | 384 |
| 合计 | 602 | 12,164 | 3,954 | 8,210 | 622 | 7,588 |

7,588 张“源 URL 有效但未交付”的图片不是整理漏掉，而是它们所在 post 因至少一张
图片缺实际 HTTP 200 路由而按整 post 零上传，且这些 identity 没有旧 active 完成
记录。交付清单的粒度是“有完成证据的一张图”，所以不为它们构造伪完成 URL。

失败日志也做了反向核对：

- `image_routes` 唯一 post 数分别为 478 / 65 / 59，与唯一主表缺路由 post 集合
  逐批双向差集 0；
- split2 的 13 个 download 失败 identity、1 个 sample-policy post 均已在交付；
- split3 的 164 个 download 失败 identity、10 个 sample-policy post 均已在交付；
- 因此累计失败日志中除预期 `image_routes` 外，没有遗留未完成 identity。

## 当前主 Parquet 的正确项

三份当前主 Parquet 合计 27,039,519 行，以下检查均为 0：

- delivery identity 不在唯一主表；
- 唯一主表中有完成证据但未交付；
- `(post_id,image_index)` 重复；
- 跨 split identity 或 post 重叠；
- image index 非原始值或重新编号；
- `image_name` 与唯一主表选择规则不一致；
- URL 不等于
  `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{image_index}.webp`；
- 空白 post/image_name/url；
- 完成证据 key 不符合 `cut/{post_id}/{image_index}.webp`。

交付中 197 张原始 `images.image_name` 为空：split1 9 张、split3 188 张，均由同一
唯一主表目录的 `actual_r2_image_name` 补齐。需要合成 `index.webp` 的主表图片均
没有完成证据，因此交付中合成名称为 0。

## 标签问题的精确范围

构建代码使用：

```sql
list_sort(list(DISTINCT normalized_label))
```

而交付文档写成“原生 metadata”。对三批所有 category/tag 边重新计算：

- `normalized_label = lower(trim(label_value))` 的不一致为 0；
- 标签成员集合丢失/增加为 0；
- 差异全部是展示大小写和由此产生的排序变化；
- 若交付意图是机器侧 canonical 标签，当前数据可用，但 README/SCHEMA 应明确写
  “normalized lowercase labels”；
- 若交付意图是保留主表展示值，则三份 Parquet、样例、manifest 哈希和 7z 都需要
  用 `label_value` 重建，不能只改文档。

| split | 受影响 post | 受影响图片行 | 不受影响图片行 |
|---|---:|---:|---:|
| split1 | 702,538 | 12,705,312 | 0 |
| split2 | 319,852 | 5,508,644 | 370 |
| split3 | 508,814 | 8,803,682 | 21,511 |

## URL 与压缩包检查

- 三份主 Parquet 全量 URL 公式错误为 0；交付文本和样例中旧
  `https://pornstar-data.mikolab.bid/` base 残留为 0。
- 正确 CDN 做了 320 个确定性 Range GET 样本：split1 100、split2 100、split3
  100，加 post `10002758` 的全部 20 张。最终 320/320 返回 HTTP 206 且 WebP
  magic 正确。并发探测有 1 个瞬时 `URLError`，串行复测 5/5 为 HTTP 206。
- 这只是新桶公开 URL 的分层抽样，不是对 2700 万对象的全量在线探测；按用户要求
  没有重做源 R2 URL 全量存在性检查。
- 三个 7z 都通过 7-Zip 完整性测试。实际解包后，split2/3 的包内 manifest
  governed 文件缺失/哈希错误均为 0；split1 缺前述 4 个内部审计文件，其他文件
  哈希错误为 0。

## 证据位置

- 聚合结果：
  `output/split_delivery_authoritative_audit_20260721/audit_summary.json`
- 原始 uploaded state 逐节点复核：
  `output/split_delivery_authoritative_audit_20260721/raw_uploaded_state_recheck.json`
- 未交付 identity：
  `output/split_delivery_authoritative_audit_20260721/excluded_images.csv`
- identity/name 双向差异：
  `output/split_delivery_authoritative_audit_20260721/identity_or_name_mismatches.csv`
- 完成证据差异：
  `output/split_delivery_authoritative_audit_20260721/completion_mismatches.csv`
- 标签成员差异：
  `output/split_delivery_authoritative_audit_20260721/label_mismatches.csv`
- display/normalized 示例：
  `output/split_delivery_authoritative_audit_20260721/normalized_vs_display_label_examples.csv`
- 可复查数据库：
  `output/split_delivery_authoritative_audit_20260721/audit.duckdb`
- 自包含 HTML 报告：
  `output/split_delivery_authoritative_audit_20260721/report.html`

HTML 的 canonical artifact 校验、打包和结构验证通过。当前机器已安装的两套
Chromium headless-shell 无法让增强阅读器离开 fallback，系统 Chrome 又不满足构建器
固定提取环境，因此浏览器级验证状态为 `structural_only`；HTML 内的语义 fallback、
payload 精确嵌入和来源结构已验证，增强交互和图表 SVG 未做浏览器认证。

`identity_or_name_mismatches.csv` 中的 `master_not_delivery` 是上述 8,210 个无完成
证据 identity，不代表完成图漏交付；真正的 `delivery_not_master` 和
`image_name_mismatch` 为 0。

## 建议动作

1. 先确认标签的对外合同：保留 canonical 小写，还是恢复 `label_value` 展示大小写。
2. 无论标签怎么选，都应重打 split1 的 7z，使包内 manifest 与附件自洽。
3. 若保留小写标签，只需修正文档和 split1 manifest 元数据后重打包；若恢复展示
   大小写，则需要重建三份 Parquet、六份样例、VALIDATION/MANIFEST 和三个 7z。
4. 不需要重跑裁切、上传、完成 manifest 或 R2 key；本次问题位于交付整理层。

## 2026-07-21 后续处置

用户已确认接受 canonical 小写字段契约。上述标签项不再作为数据错误：
`category` / `post_tag` 的权威定义是唯一主表
`post_labels.normalized_label`，即 `lower(trim(label_value))` 后按 post 去重、排序。

已完成对应修正：

- 三个构建器和 split1/2/3 当前交付文档均已改为这一明确契约；
- 三份主 Parquet 未重建，SHA-256 保持审计时的原值；
- split1 manifest context 已补 `public_base_url`；
- 三份 manifest 已刷新，三份 7z 已按 manifest 全量重建并逐项解包校验；
- split1 之前缺失的 4 个 `_internal_audit` 文件已包含在新压缩包内。

完整修正证据见
`docs/plans/2026-07-21-split-delivery-canonical-lowercase-consistency-fix-result.md`。
