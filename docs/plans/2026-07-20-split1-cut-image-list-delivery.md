# Split1 Cut Image List Delivery Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 在 `F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720` 生成 split1 完整裁切 post 的逐图交付包，并把不完整 post 保留为内部审计证据。

**Architecture:** 以四节点回收的 702,847 个 split1 post ID 为集合边界，以全量 metadata inventory 提供图片 identity、图片名和 post category/tag，以逐图路由的 post 完整性判断排除 478 个 fail-closed post。主表只输出能够由旧完成 manifest 或 split1 新上传 state 证明已存在的 cut key；交付根目录只保留一个用户主 Parquet，内部集合差异放入 `_internal_audit`。

**Tech Stack:** Python 3.12、DuckDB、PyArrow、Parquet、JSON/CSV、PowerShell、Git。

---

### Task 1: 固化输入、输出和证据边界

**Files:**
- Read: `output/split1_execution_handoff_20260720T0850Z/lists/input/four_node_shards_v2/split_1_first_batch_hits/*/post_ids.txt`
- Read: `input/pornpics_post_image_routes_20260715.parquet`
- Read: `F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_full_metadata_inventory_20260715/images.parquet`
- Read: `F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_full_metadata_inventory_20260715/image_actual_r2_url.parquet`
- Read: `F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_full_metadata_inventory_20260715/post_labels.parquet`
- Read: split1 四节点 `uploaded_state.jsonl`
- Read: `/opt/pornpics-cut-700w/input/shared/active_completed_manifest_v2.parquet`

**Step 1: 核对 split1 post 集合**

确认四个分片并集为 702,847，节点间交集为 0，并与回收 manifest 一致。

**Step 2: 计算 post 级路由完整性**

仅当 post 的每个 route image 都有 `source_is_valid=true`、HTTP 200 且非空 source URL 时，才进入主表。预期为 702,369 个完整 post、12,701,997 个 image identity；478 个不完整 post、9,795 个 image identity 进入内部审计。

**Step 3: 建立完成证据集合**

合并 active completed manifest 与四节点 split1 uploaded state，按 `(post_id,image_index)` 去重，并校验 key 严格等于 `cut/{post_id}/{image_index}.webp`。

### Task 2: 实现可重复的交付构建器

**Files:**
- Create: `build_split1_cut_delivery.py`
- Create: `tests/test_build_split1_cut_delivery.py`

**Step 1: 编写失败优先的纯函数测试**

覆盖 cut key/URL 构造、image_name 回退、label 规范化字段选择和输出路径保护。

**Step 2: 实现流式 DuckDB 构建**

主表字段固定为：

`post_id, image_name, image_index, url, category, post_tag`

- `post_id`: string
- `image_name`: inventory `images.image_name`；为空时依次回退到 `image_actual_r2_url.actual_r2_image_name` 和 `{image_index}.webp`
- `image_index`: int32，保留原始索引
- `url`: canonical R2 base URL + `cut/{post_id}/{image_index}.webp`
- `category`: `post_labels.label_type='category'` 的去重、排序 `normalized_label`，原生 `list<string>`
- `post_tag`: `post_labels.label_type='tag'` 的去重、排序 `normalized_label`，原生 `list<string>`

不输出 title、description、原始 URL、Gemini target 标签或内部状态字段。

**Step 3: 生成交付附属文件**

交付根目录只放一个主 Parquet，另附：

- `README.md`
- `SCHEMA.md`
- `VALIDATION.json`
- `MANIFEST.json`
- `selection_and_completion_logic_20260720.md`
- `open_with_duckdb.sql`
- `sample_head20.csv`
- `sample_random100.csv`

`_internal_audit` 保存 478 个不完整 post、9,795 个相关 image identity、完成证据差异和构建日志。

### Task 3: 执行全量校验

**Files:**
- Verify: `F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720\pornpics_split1_cut_complete_images_20260720.parquet`

**Step 1: 校验集合**

验证主表与“split1 完整 post 的 inventory image identity”双向差集均为 0；主表每个 identity 都必须在完成证据集合中。

**Step 2: 校验 schema 和字段**

验证 6 列顺序及类型、identity 唯一、URL/key 规则、非空 post/image/url、标签为非空 list 且每个 post 的 category/tag 均与 inventory 聚合完全一致。

**Step 3: 校验计数与摘要**

预期主表 12,701,997 行、702,369 post；内部隔离 478 post、9,795 images。计算所有交付文件大小及 SHA-256，写入 MANIFEST。

### Task 4: 交付记录与版本同步

**Files:**
- Create: `docs/plans/2026-07-20-split1-cut-image-list-delivery-result.md`

**Step 1: 记录真实结果**

写入最终行数、post 数、标签覆盖、fallback 数量、集合差异、文件路径、大小和 SHA-256。

**Step 2: 运行验证**

Run:

```powershell
F:\mikomiko\cut-codex-r2-audit\.venv\Scripts\python.exe -m pytest -q
F:\mikomiko\cut-codex-r2-audit\.venv\Scripts\python.exe -m ruff check build_split1_cut_delivery.py tests/test_build_split1_cut_delivery.py
```

**Step 3: 提交并推送专用分支**

提交实现与结果记录，推送 `codex/pornpics-r2-audit`；不提交生成的千万行数据文件、运行日志或任何凭据。
