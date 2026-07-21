# Split2/Split3 Public CDN Rebuild Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Rebuild the split2 and split3 delivery packages so every `url` points to the verified public CDN for `pornpics-cropped-v1`, while preserving all non-URL data and completion evidence exactly.

**Architecture:** Lock both builders to the same canonical public base already used by split1, generate corrected packages into isolated staging directories, and compare them against the superseded packages at image grain. Only after all data, HTTP, manifest, and archive checks pass, atomically replace the two user-facing directories and retain the old packages under a clearly named superseded directory.

**Tech Stack:** Python 3.12, PyArrow, DuckDB, pytest, Ruff, PowerShell, 7-Zip.

---

### Task 1: Lock the builders to the target public CDN

**Files:**
- Modify: `build_split2_cut_delivery.py`
- Modify: `build_split3_cut_delivery.py`
- Modify: `tests/test_build_split2_cut_delivery.py`
- Create: `tests/test_build_split3_cut_delivery.py`

**Steps:**

1. Change both `DEFAULT_R2_BASE_URL` constants to
   `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/`.
2. Update the split2 regression test so the canonical target CDN is accepted and the old source domain is rejected.
3. Add the equivalent split3 regression test.
4. Run the focused tests and Ruff; expected result is zero failures and zero lint errors.

### Task 2: Build corrected packages in isolation

**Files:**
- Generate: `split2_20260720.corrected-staging`
- Generate: `split3_20260720.corrected-staging`

**Steps:**

1. Run both builders with explicit staging output paths.
2. Confirm their `VALIDATION.json` files report `passed`.
3. Create `1full-pornpics_split2_20260720.7z` and
   `1full-pornpics_split3_20260720.7z` inside the staging packages.
4. Run `7z t` on both archives; expected result is `Everything is Ok`.

### Task 3: Prove the rebuild did not alter data semantics

**Files:**
- Read: old and corrected split2/split3 Parquet files
- Read: active completed manifest and split2/split3 uploaded-state evidence

**Steps:**

1. Verify exact schema, row count, post count, unique identity count, and unique URL count.
2. Compare `post_id,image_name,image_index,category,post_tag` with `EXCEPT ALL` in both directions; expected differences are 0/0 for each split.
3. Verify every old URL used the superseded source base and every corrected URL uses the target CDN plus the canonical cut key.
4. Verify the corrected main tables equal their completion-evidence sets in both directions.
5. Verify split1/split2/split3 have no overlapping `(post_id,image_index)` identities.
6. Verify category/tag lists, original indices, and image names did not drift.

### Task 4: Verify public serving and package integrity

**Files:**
- Read: corrected Parquet samples, `MANIFEST.json`, `VALIDATION.json`, and both 7z files

**Steps:**

1. Recheck all 20 keys for post `10002758` through the corrected CDN.
2. Probe a deterministic sample from both corrected packages and require an image response.
3. Recompute every file size and SHA-256 listed by each Manifest.
4. Confirm samples and README use only the target CDN.
5. Confirm no secret values or R2 API endpoints appear in user-facing data.

### Task 5: Replace the user-facing packages safely

**Files:**
- Move old packages under `_superseded_wrong_base_20260721T<time>`
- Move corrected packages to `split2_20260720` and `split3_20260720`
- Update: split2/split3 result records and URL diagnosis record

**Steps:**

1. Resolve and verify all source, staging, backup, and final paths remain under the intended PornPics delivery parent.
2. Move the two current packages into separate split2/split3 backup subdirectories.
3. Move the validated staging packages into the original user-facing paths.
4. Re-run final URL, count, Manifest, and 7z checks from the final paths.
5. Commit only source, tests, and documentation; push the dedicated branch.
