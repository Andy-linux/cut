# Split3 cut 图片名单独立交付结果（2026-07-21）

## 结论

已参考 `split1_20260720` 和 `split2_20260720` 的图片级交付方式，把 split3
执行结果单独整理到：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\split3_20260720`

split3 使用独立目录、主文件名、README、Manifest、Validation 和内部审计目录，
不会与 split1、split2 混放。

主交付文件：

`pornpics_split3_cut_record_images_20260720.parquet`

- 行数：8,825,193
- post：509,895
- 唯一 `(post_id,image_index)`：8,825,193
- 唯一 URL：8,825,193
- 大小：37,231,680 bytes
- SHA-256：
  `e18e3dd14a02d20a62f9fa6d4ef9bcd5f897a7bd0b9e601031166d54c3530d36`

整包交付文件：

`1full-pornpics_split3_20260720.7z`

- 大小：36,997,897 bytes
- SHA-256：
  `1ed2e9dabd04a9626b7fb763d1a1dd3330f4013604f6b1e3f4feb2d5861605ba`
- `7z t`：通过

## URL 规则

字段 `url` 严格写为：

`https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{原始 image_index}.webp`

全表复核结果：

- URL 与公式不一致：0
- 非指定 base URL：0
- image index 重编号：0

## 完成证据口径

split3 输入边界：

- 509,917 个 post
- 8,825,645 个图片 identity

主表仅包含命中本轮 split3 `uploaded_state` 或 active completed manifest 的图片：

- 本轮 split3 uploaded state：5,297,263 张
- 命中旧 completed manifest：3,527,930 张
- 两者重叠：0
- 完成证据并集：8,825,193 张

主表与完成证据并集的双向差集均为 0。

59 个路由不完整 post 共 1,091 张图片。其中 37 个 post 的 639 张图片已有旧
cut 完成记录，继续进入交付；其余 452 张没有完成证据，不进入主表，也不构造
伪完成 URL。没有重新探测全量实际 R2 URL。

## 字段

主表字段与 split1、split2 一致：

`post_id, image_name, image_index, url, category, post_tag`

`category` 和 `post_tag` 保持 `list<string>`；缺少标签时保留类型稳定的空列表，
不删除已完成图片。

## 验证

- 生成器 `VALIDATION.json`：`passed`
- schema 名称和类型：通过
- 核心字段 null/空值：0
- identity 重复：0
- URL 重复：0
- URL 公式错误：0
- 主表缺完成证据：0
- 完成证据未进入主表：0
- 452 张未确认图片误入主表：0
- Manifest 中 14 个受管文件大小或 SHA-256 不一致：0
- 7z 完整性测试：通过
- 与错误 base 旧包相比，五个非 URL 字段全量漂移：0
- 与 split1、split2 的 post 交集：0 / 0

相关实现：

- `build_split3_cut_delivery.py`
