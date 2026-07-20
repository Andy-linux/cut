# Split1 Cut-Record Delivery Correction Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 把 split1 交付主表从“仅完整 post”修正为“当前 split1 中所有有本轮成功或旧 cut manifest 记录的图片”，并同步修正全部说明、统计和校验口径。

**Architecture:** 保持当前 split1 的 702,847 个 post 与 12,711,792 个 route image identity 为边界，将 9,107,746 条本轮 uploaded state 和 3,597,566 条旧完成 manifest 命中按 `(post_id,image_index)` 无重叠合并，得到 12,705,312 个交付 identity。主 Parquet 直接从 full metadata inventory 补齐六列 metadata；6,480 个没有 cut 证据的 identity 只保留在内部审计。上游 `第一批结果整合` 的 1,740,713 封面图/715,293 post 与当前实际 split1 的子集关系写入 README 和 MANIFEST，避免再次混淆封面层、检测层和 post 全图层。

**Tech Stack:** Python 3.12、DuckDB、PyArrow、Parquet、JSON/CSV、PowerShell、Git。

---

### Task 1: 增加 cut-record 交付口径测试

**Files:**
- Modify: `tests/test_build_split1_cut_delivery.py`
- Modify: `build_split1_cut_delivery.py`

**Step 1: 添加预期常量和选择语义测试**

验证：

```text
12,711,792 = 9,107,746 + 3,597,566 + 6,480
12,705,312 = 9,107,746 + 3,597,566
```

并要求输出选择基于完成证据，而不是 post 路由是否整组完整。

**Step 2: 运行测试确认旧实现不满足新口径**

Run:

```powershell
D:\workspace\cut-codex-r2-audit\.venv\Scripts\python.exe -m pytest -q tests/test_build_split1_cut_delivery.py
```

Expected: 新的 cut-record 口径测试失败。

### Task 2: 修改主表集合与来源说明

**Files:**
- Modify: `build_split1_cut_delivery.py`

**Step 1: 引入 first-batch 来源 Parquet**

新增输入：

`D:\workspace\2.5数据收集\gallery二次探索\out\gallery_category_tag_cover_dataset_20260712\第一批结果整合\gallery_category_tag_cover_first_batch_hits_20260716.parquet`

验证并记录：

- source cover rows：1,740,713
- source posts：715,293
- source rows in current split1：1,713,975
- current split1 posts：702,847
- source-only posts：12,446

**Step 2: 以 completion evidence 选择主表**

从 split1 全部 inventory image identity 中，仅保留命中
`completion_evidence` 的记录，预期：

- rows / unique identity / unique URL：12,705,312
- posts：702,538
- 完整 post：702,369
- 有部分旧 cut 记录的不完整 post：169

**Step 3: 保持六列 metadata**

主表仍固定为：

`post_id, image_name, image_index, url, category, post_tag`

3,315 个补回 identity 必须全部满足：

- inventory image 匹配
- 非空 image name
- category list 非空
- post_tag list 非空
- active manifest 命中

### Task 3: 修正内部审计与用户文档

**Files:**
- Regenerate: `README.md`
- Regenerate: `SCHEMA.md`
- Regenerate: `VALIDATION.json`
- Regenerate: `MANIFEST.json`
- Regenerate: `selection_and_completion_logic_20260720.md`
- Regenerate: `selection_summary_20260720.csv`
- Regenerate: `sample_head20.csv`
- Regenerate: `sample_random100.csv`
- Regenerate: `_internal_audit/*`

**Step 1: 修正文档粒度**

主表粒度改为“一张有本轮成功或旧 cut manifest 记录的 split1 图片”，不再声称所有主表 post 都是完整 post。

**Step 2: 明确三层口径**

- 上游封面层：1,740,713 图片 / 715,293 post
- 当前实际 split1：702,847 post / 12,711,792 全图 identity
- cut-record 交付层：702,538 post / 12,705,312 图片

**Step 3: 修正审计语义**

478 个路由不完整 post 的 9,795 张图仍保留审计：

- 3,315 张旧 cut 记录：进入主表
- 6,480 张无 cut 记录：不进入主表

### Task 4: 安全替换交付目录并独立复核

**Files:**
- Build: `D:\workspace\2.5数据标注\输入名单\gallery\split1_20260720.corrected-building`
- Replace: `D:\workspace\2.5数据标注\输入名单\gallery\split1_20260720`
- Archive: `D:\workspace\2.5数据标注\输入名单\gallery\_archive\split1_20260720_pre_cut_record_scope_*`

**Step 1: 在新目录完整构建**

不覆盖现有交付；先生成 corrected-building 并完成所有校验。

**Step 2: 独立校验最终候选**

验证：

- 主 Parquet 12,705,312 行
- 702,538 post
- identity/URL 唯一
- 3,315 补回 identity 全部在主 Parquet
- 6,480 无 cut identity 全部不在主 Parquet
- schema、label、URL、完成证据差异均为 0
- 交付目录只有一个 Parquet
- MANIFEST 文件集合、大小、SHA-256 全部一致

**Step 3: 保留旧包并切换**

同盘移动旧包至 `_archive`，再把已经验证的 corrected-building 移到正式路径；不删除旧包。

### Task 5: 测试、记录与推送

**Files:**
- Modify: `docs/plans/2026-07-20-split1-cut-image-list-delivery-result.md`
- Create: `docs/plans/2026-07-20-split1-cut-record-delivery-correction-result.md`

**Step 1: 运行完整验证**

Run:

```powershell
D:\workspace\cut-codex-r2-audit\.venv\Scripts\python.exe -m pytest -q
D:\workspace\cut-codex-r2-audit\.venv\Scripts\python.exe -m ruff check build_split1_cut_delivery.py tests/test_build_split1_cut_delivery.py
D:\workspace\cut-codex-r2-audit\.venv\Scripts\python.exe -m py_compile build_split1_cut_delivery.py
git diff --check
```

Expected: 全部通过。

**Step 2: 写入真实结果**

记录新主文件路径、行数、post 数、大小、SHA-256、补回/排除数量和旧包归档路径。

**Step 3: 提交并推送**

仅提交代码、测试和文档，推送 `codex/gallery-r2-audit`；不提交生成数据、审计运行文件或凭据。
