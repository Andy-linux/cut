# Split Delivery Canonical Lowercase Consistency Fix Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 接受 `category` 与 `post_tag` 的 canonical 小写契约，修正 split1/2/3 交付文档、manifest 与压缩包之间的不一致，同时保证三份主 Parquet 字节不变。

**Architecture:** 以唯一主表的 `post_labels.normalized_label` 为字段权威来源，明确其语义为 `lower(trim(label_value))` 后去重、排序；修正三个构建器的文档模板，随后只刷新现有交付目录中的说明文件、manifest 哈希和 7z 封装。主数据文件、裁切结果、R2 key 与 URL 不参与重算。

**Tech Stack:** Python 3.12、PyArrow/DuckDB 现有构建器、JSON manifest、7-Zip、pytest/Ruff。

---

### Task 1: 锁定不可变数据与回归契约

**Files:**
- Modify: `tests/test_build_split1_cut_delivery.py`
- Modify: `tests/test_build_split2_cut_delivery.py`
- Modify: `tests/test_build_split3_cut_delivery.py`

1. 为 canonical 小写字段语义增加回归断言。
2. 为 split1 manifest 的 `public_base_url` 上下文增加断言。
3. 记录三份主 Parquet 的基线 SHA-256，后续验证必须完全一致。

### Task 2: 修正构建器生成内容

**Files:**
- Modify: `build_split1_cut_delivery.py`
- Modify: `build_split2_cut_delivery.py`
- Modify: `build_split3_cut_delivery.py`

1. 将 README、SCHEMA、筛选逻辑中的“原生 metadata”改为 canonical 小写契约。
2. 明确 `category` / `post_tag` 来自 `post_labels.normalized_label`，等价于 `lower(trim(label_value))` 后去重、排序。
3. 为 split1 manifest context 补齐规范化后的 `public_base_url`。

### Task 3: 修正现有三份交付目录

**Files:**
- Modify: `F:/examplecorp/2.5数据标注/输入名单/gallery/split1_20260720/README.md`
- Modify: `F:/examplecorp/2.5数据标注/输入名单/gallery/split1_20260720/SCHEMA.md`
- Modify: `F:/examplecorp/2.5数据标注/输入名单/gallery/split1_20260720/selection_logic.md`
- Modify: 对应 split2、split3 的同名文件
- Modify: 三个目录的 `MANIFEST.json`

1. 原位修正文档，不修改主 Parquet。
2. split1 manifest context 增加正确 CDN `public_base_url`。
3. 按目录实际受管文件重新计算 size 与 SHA-256。

### Task 4: 重建自包含压缩包

**Files:**
- Modify: 三个交付目录中的 `.7z` 包

1. 先在审计输出目录保存旧压缩包副本及哈希。
2. 使用 manifest 管理的全部文件加 `MANIFEST.json` 重建每个 7z。
3. 确认 split1 新包包含此前遗漏的 4 个 `_internal_audit` 文件。

### Task 5: 验证与结果记录

**Files:**
- Modify: `docs/plans/2026-07-21-split-delivery-authoritative-inventory-audit-result.md`
- Add: `docs/plans/2026-07-21-split-delivery-canonical-lowercase-consistency-fix-result.md`

1. 校验三份主 Parquet SHA-256 未变。
2. 校验 manifest 与实际文件逐项一致，7z 完整性通过且内容集合等于 manifest 文件集合加 manifest 自身。
3. 校验三份交付文档不再错误宣称原生大小写，且 CDN base 一致。
4. 运行相关测试、完整测试与 Ruff，记录证据并推送专用分支。
