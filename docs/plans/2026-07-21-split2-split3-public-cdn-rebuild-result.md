# Split2/Split3 Public CDN 重建结果（2026-07-21）

## 结论

split2 和 split3 已在原用户交付路径完成重建，`url` 统一改为：

`https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{原始 image_index}.webp`

旧源站 `https://pornstar-data.mikolab.bid/` 已从两个当前交付包的 Parquet、样本、
README、Validation、Manifest 和审计文本中清除。

## 当前交付

### Split2

- 目录：`F:\mikomiko\2.5数据标注\输入名单\pornpics\split2_20260720`
- 图片：5,509,014
- post：319,871
- 主 Parquet SHA-256：
  `e6ce3788394fdab73427ecbf564fb8e0e27957b110788add1d8d33b12e11ddd0`
- 7z SHA-256：
  `46c6857627597d4767db95347f7d5e8fd8b399df645ec6b894122a93953d9a9c`

### Split3

- 目录：`F:\mikomiko\2.5数据标注\输入名单\pornpics\split3_20260720`
- 图片：8,825,193
- post：509,895
- 主 Parquet SHA-256：
  `e18e3dd14a02d20a62f9fa6d4ef9bcd5f897a7bd0b9e601031166d54c3530d36`
- 7z SHA-256：
  `1ed2e9dabd04a9626b7fb763d1a1dd3330f4013604f6b1e3f4feb2d5861605ba`

## 数据语义验证

- split2 非 URL 五字段全量漂移：0
- split3 非 URL 五字段全量漂移：0
- split2 完成证据双向差集：0 / 0
- split3 完成证据双向差集：0 / 0
- split1/split2、split1/split3、split2/split3 的 post 交集：0 / 0 / 0
- 空核心字段：0
- 重复 identity：0
- 重复 URL：0
- 旧源站 URL：0
- R2 API endpoint URL：0
- Manifest 受管文件哈希异常：0
- 两个 `VALIDATION.json`：`passed`
- 两个 7z 完整性测试：通过

公开 CDN 共检查 140 条，其中包含 `post_id=10002758` 的全部 20 张；最终均读到
`image/webp` 和有效 RIFF/WEBP magic。首次并发探测有 1 次 TLS EOF，单 key 连续
重试 5 次均返回 206，判定为瞬态连接错误，不是对象缺失。

## 旧错误包

旧包没有删除，分别保存在：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\_superseded_wrong_base_20260721T024750Z`

该目录明确标记为 superseded，不应继续对外交付。
