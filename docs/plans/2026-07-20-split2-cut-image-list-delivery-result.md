# Split2 cut 图片名单独立交付结果（2026-07-20）

## 结论

已参考 `split1_20260720` 的图片级交付方式，把 split2 执行结果单独整理到：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\split2_20260720`

split2 与 split1 使用不同目录、不同主文件名、不同 README/Manifest/Validation
和独立审计目录，不会混放或混淆。

主交付文件：

`pornpics_split2_cut_record_images_20260720.parquet`

- 行数：5,509,014
- post：319,871
- 唯一 `(post_id,image_index)`：5,509,014
- 唯一 URL：5,509,014
- 大小：25,201,155 bytes
- SHA-256：
  `e6ce3788394fdab73427ecbf564fb8e0e27957b110788add1d8d33b12e11ddd0`

便于整体交付的 7z：

`1full-pornpics_split2_20260720.7z`

- 大小：24,998,727 bytes
- SHA-256：
  `46c6857627597d4767db95347f7d5e8fd8b399df645ec6b894122a93953d9a9c`
- `7z t`：通过；归档包含用户侧文件和独立内部审计目录。

## URL 规则

字段 `url` 严格写为：

`https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{原始 image_index}.webp`

独立全表复核：

- URL 与上述公式不一致：0
- 非目标 `cdnbox8.com` host：0
- image index 重编号：0

## 选择和排除口径

split2 输入边界：

- 319,936 个 post
- 5,510,292 个图片 identity

主表必须命中 split2 四节点 `uploaded_state` 或 active completed manifest。
本次 active completed manifest 与 split2 交集为 0；主表 5,509,014 张全部
来自本轮已回收的 split2 uploaded state。主表与 uploaded state 双向差集均为 0。

65 个路由不完整 post 共 1,278 张图片，全部没有 cut 完成证据，因此整 post
fail-closed，不进入主表，也不构造伪完成 URL。其明细保存在交付目录的
`_internal_audit` 中。

没有重新请求或扫描 27,606,303 张图的实际 R2 URL；使用的是此前已经验证过的
权威路由结果和本轮上传完成记录。

## Metadata 空标签边界

字段保持与 split1 一致：

`post_id, image_name, image_index, url, category, post_tag`

split2 中确有 metadata 空标签，不应因此删除已经成功裁切和上传的图片：

- 23 个 post 的 `category=[]`，对应 450 张图
- 68,005 个 post 的 `post_tag=[]`，对应 1,203,079 张图
- 其中 19 个 post 的 category/tag 都没有来源值，对应 370 张图

这些值以类型稳定的 `list<string>` 空列表交付，null list 为 0；完整明细是
`_internal_audit/split2_empty_label_posts_20260720.csv`。

## 验证

生成器自身验证 `VALIDATION.json` 为 `passed`。另做了一次不依赖生成器
中间关系的独立复核：

- schema 名称和类型与 split1 交付契约一致
- 主表行数、post 数、identity 数、URL 数符合预期
- 主表与 uploaded state 双向差集：0 / 0
- URL 公式错误和错误 host：0 / 0
- category/post_tag 与权威 `post_labels.parquet` 不一致：0
- null 核心字段和 null 标签列表：0 / 0
- 顺序扫描 5,509,014 行，按数值 post ID、原始 image index 的物理顺序违例：0
- Manifest 中 14 个受管文件的大小和 SHA-256 不一致：0
- 7z 完整性测试：通过
- 与错误 base 旧包相比，五个非 URL 字段全量漂移：0
- 与 split1、split3 的 post 交集：0 / 0

相关实现：

- `build_split2_cut_delivery.py`
- `tests/test_build_split2_cut_delivery.py`

构建过程中两个失败的原子 staging 尝试没有混入交付目录，已保留到
`output/split2_delivery_build_20260720/failed_attempts` 供内部审计。
