# Split1 Public CDN URL Correction Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 将 split1 交付包的公开图片 URL 从不可直接读取的 R2 S3 API 地址修正为 `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{image_index}.webp`。

**Architecture:** 不改生产对象、R2 key、裁切结果、输入 identity、标签或完成证据，只修正交付层 URL 构造合约。先通过测试锁定 CDN base URL 和 key 拼接，再生成候选交付包，独立核验 12,705,312 行集合不变、URL 全部符合 CDN 规则，最后归档旧包并原子切换正式目录。

**Tech Stack:** Python 3.12、DuckDB、PyArrow/Parquet、pytest、Ruff、PowerShell、Git。

---

### Task 1: 锁定公开 CDN URL 合约

**Files:**
- Modify: `tests/test_build_split1_cut_delivery.py`
- Modify: `build_split1_cut_delivery.py:57-119`

**Step 1: Write the failing test**

将 URL 测试改为：

```python
assert build_cut_url(
    "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/",
    "64543337",
    9,
) == (
    "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
    "cut/64543337/9.webp"
)
```

并验证 R2 S3 API 桶路径不再是默认交付 URL。

**Step 2: Run test to verify it fails**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_build_split1_cut_delivery.py -q
```

Expected: 旧的 `/pornpics-cropped-v1/` 后缀约束导致 CDN base 测试失败。

**Step 3: Implement the minimal correction**

- 将 `DEFAULT_R2_BASE_URL` 改为 CDN base URL；
- URL 校验要求 HTTPS、无 query/fragment，并与精确 CDN host/root 合约一致；
- 保持 `build_cut_key()` 和 image identity 逻辑不变。

**Step 4: Run focused verification**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_build_split1_cut_delivery.py -q
.\.venv\Scripts\python.exe -m ruff check build_split1_cut_delivery.py tests\test_build_split1_cut_delivery.py
```

Expected: all pass。

### Task 2: 生成并核验候选交付包

**Files:**
- Generate: `F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720.cdn-corrected-building\`

**Step 1: Run the builder**

使用既有 split1 routes、uploaded state、active completed manifest、metadata inventory 和第一批来源清单，输出到独立候选目录。

**Step 2: Verify the immutable data scope**

候选主表必须满足：

```text
rows = 12,705,312
posts = 702,538
distinct(post_id,image_index) = 12,705,312
distinct(url) = 12,705,312
```

并与旧正式主表按 `(post_id,image_index,image_name,category,post_tag)` 做集合和字段对比，差异为 0。

**Step 3: Verify the corrected URL contract**

- 所有 URL 等于 CDN base URL 加 `cut/{post_id}/{image_index}.webp`；
- 旧 `r2.cloudflarestorage.com` URL 数为 0；
- 随机抽样执行 HTTP 读取，必须返回图片响应；
- Manifest 内全部文件的 size/SHA-256 与磁盘一致。

### Task 3: 安全切换正式交付目录

**Files:**
- Archive: `F:\mikomiko\2.5数据标注\输入名单\pornpics\_archive\split1_20260720_pre_cdn_url_correction_<timestamp>\`
- Replace: `F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720\`

**Step 1: Archive the old package**

整体移动旧正式目录，保留旧 Parquet、README、样本、审计和 Manifest，不删除或覆盖。

**Step 2: Promote the candidate**

将校验通过的候选目录移动为正式目录。

**Step 3: Re-open and verify**

从正式路径重新读取 Parquet，重复行数、identity、URL 合约、Manifest 和单 Parquet 检查。

### Task 4: 记录、完整验证并推送

**Files:**
- Modify: `docs/plans/2026-07-20-split1-cut-record-delivery-correction-result.md`
- Create: `docs/plans/2026-07-20-split1-public-cdn-url-correction-result.md`

**Step 1: Record the correction**

记录旧/新 URL、影响边界、正式主表哈希、归档路径以及 HTTP 抽样结论。

**Step 2: Run full verification**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check build_split1_cut_delivery.py tests\test_build_split1_cut_delivery.py
.\.venv\Scripts\python.exe -m py_compile build_split1_cut_delivery.py tests\test_build_split1_cut_delivery.py
git diff --check
```

Expected: all pass。

**Step 3: Commit and push**

```powershell
git add build_split1_cut_delivery.py tests/test_build_split1_cut_delivery.py docs/plans/2026-07-20-split1-cut-record-delivery-correction-result.md docs/plans/2026-07-20-split1-public-cdn-url-correction-result.md
git commit -m "fix: use public CDN URLs in split1 delivery"
git push origin codex/pornpics-r2-audit
```

