# Split Delivery Canonical Lowercase 一致性修正结果

## 结论

已接受并固化 canonical 小写契约，原先审计发现的交付说明、split1 manifest
上下文和 split1 压缩包缺附件问题均已修正。没有重算主 Parquet，没有重跑裁切或
上传，也没有更改 R2 key、完成证据或公开 URL。

字段正式定义：

- `category` / `post_tag` 来自唯一主表 `post_labels.normalized_label`；
- `normalized_label = lower(trim(label_value))`；
- 同一 post 内去重、排序；
- 无标签时保持类型稳定的空 `list<string>`。

## 已修正内容

1. `build_split1_cut_delivery.py`、`build_split2_cut_delivery.py`、
   `build_split3_cut_delivery.py` 的 README、SCHEMA、选择逻辑模板不再写成
   “原生 metadata”，而是明确 canonical 小写来源和变换。
2. split1 构建器的 manifest context 新增规范化后的 `public_base_url`，并有回归测试。
3. 当前 split1/2/3 交付目录共 9 份说明文件已原位同步修正。
4. 三份 manifest 已按当前受管文件重新计算 bytes 与 SHA-256；三个 context 的
   `public_base_url` 都是：
   `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/`。
5. 三份 7z 已重建并完整解包复核。split1 包现在包含此前遗漏的：
   `_internal_audit/build.log`、`completion_evidence_summary.json`、
   `split1_incomplete_images_20260720.csv`、
   `split1_incomplete_posts_20260720.csv`。

## 主数据不变证明

| split | 主表行数 | 主 Parquet SHA-256 |
|---|---:|---|
| split1 | 12,705,312 | `ab825cb1bf9419767b11111c363225d1cd58cc7effb46ebad1c7f53a517025f0` |
| split2 | 5,509,014 | `e6ce3788394fdab73427ecbf564fb8e0e27957b110788add1d8d33b12e11ddd0` |
| split3 | 8,825,193 | `e18e3dd14a02d20a62f9fa6d4ef9bcd5f897a7bd0b9e601031166d54c3530d36` |

三份哈希与修正前审计基线完全一致，因此 27,039,519 行交付数据没有被改写。

## Manifest 与压缩包结果

| split | manifest 受管文件 | 7z 成员 | 新 7z SHA-256 |
|---|---:|---:|---|
| split1 | 13 | 14 | `e26c4ee71e6c6340546b0e5c7e3171ee0d1c053a0924a45bd7f337605ca66b7a` |
| split2 | 14 | 15 | `5adf65cc0fa25ce23cd79ca5d0e4bcdcc484fc5acd127326195faa241135a172` |
| split3 | 14 | 15 | `61de765c77060295864cf51e1458bfbe19b672d617183ac860337f543995efda` |

7z 成员数比 manifest 受管文件多 1，是包内自身的 `MANIFEST.json`。每份包均已：

- 通过 `7z t` 完整性检查；
- 解包后成员集合与 manifest 受管集合加 `MANIFEST.json` 精确相等；
- 所有受管成员逐项通过 bytes 与 SHA-256 校验；
- 包内 manifest 与交付目录 manifest 字节一致。

## 保留与审计证据

原 7z 未丢失，已备份到：

`output/split_delivery_canonical_label_fix_20260721/original_archives/`

机器可读结果：

`output/split_delivery_canonical_label_fix_20260721/refresh_result.json`

可复用刷新脚本：

`refresh_split_delivery_packages.py`

脚本在执行前锁定三份主 Parquet SHA-256，拒绝哈希漂移；刷新 manifest 时排除
manifest 自身和 7z；构包后必须完整解包并逐项复核，失败时不会替换当前交付包。

只读复核入口：

`verify_split_delivery_packages.py`

最终验证结果：

- 只读交付复核：`status=ok`，三份主 Parquet、manifest、7z 成员和哈希均通过；
- 完整测试：`164 passed`；
- 本次涉及的构建器、刷新/复核脚本和测试：Ruff 全部通过；
- 语法编译与 `git diff --check` 通过。

补充：全仓库 Ruff 仍报告 4 个本次范围外的既有问题，位于
`monitor_post_crop.py` 和 `wds_r2_pipeline.py`；本次没有顺手修改这些无关文件。
