# Skip Completed cut_700w Manifest Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Preserve the `6,436,400` previously cloned `cut/` objects and make the three-batch crop pipeline process only output identities absent from the authoritative completed manifest.

**Architecture:** Add an independently confirmed completed-manifest input whose `(post_id, image_index, new_r2_key)` rows are validated and loaded as compact identity tokens. Bind that manifest to the run fingerprint, subtract its identities before download/crop/upload, and keep this immutable preservation rule active even when `--force` ignores the current run state.

**Tech Stack:** Python 3.12, PyArrow Parquet streaming, pytest, existing post-level download/process/upload executors.

---

### Task 1: Completed-manifest contract

**Files:**
- Modify: `tests/test_post_crop_pipeline.py`
- Modify: `post_crop_pipeline.py`

**Step 1: Write the failing tests**

Add tests for a wished-for `load_completed_output_tokens(...)` API:

- accepts a sorted or unsorted valid manifest containing `post_id`, `image_index`, and `new_r2_key`;
- returns one compact token for every unique identity;
- rejects null/negative identities;
- rejects duplicate `(post_id, image_index)`;
- rejects a `new_r2_key` that is not exactly `cut/{post_id}/{image_index}.webp`;
- rejects an unexpected manifest SHA-256 or row count.

**Step 2: Run tests to verify RED**

Run:

```bash
.venv/Scripts/python -m pytest tests/test_post_crop_pipeline.py -k completed_manifest -q
```

Expected: collection/import failure because the completed-manifest loader does not exist.

**Step 3: Implement the minimal loader**

Stream the three required columns with PyArrow, validate every row and the independent SHA/row confirmations, and store only a fixed-size BLAKE2 token per identity. Do not call R2 and do not trust arbitrary target keys.

**Step 4: Run tests to verify GREEN**

Run the same focused pytest command and expect all selected tests to pass.

### Task 2: CLI and run identity

**Files:**
- Modify: `tests/test_post_crop_pipeline.py`
- Modify: `post_crop_pipeline.py`
- Modify: `.env.example`

**Step 1: Write the failing tests**

Cover:

- `POST_CROP_COMPLETED_MANIFEST_PARQUET`;
- required independent `POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256`;
- required independent `POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS`;
- run fingerprint changes when the completed-manifest identity changes.

**Step 2: Verify RED**

Run the focused CLI/fingerprint tests and confirm failure is caused by missing arguments/identity binding.

**Step 3: Implement minimal parsing and fingerprint binding**

Add CLI/env inputs, require all three completed-manifest values together, validate SHA syntax and positive row count, and include the manifest file identity plus confirmed SHA/rows in fingerprint v3.

**Step 4: Verify GREEN**

Run focused tests and confirm pass.

### Task 3: Preserve old outputs in the processing flow

**Files:**
- Modify: `tests/test_post_crop_pipeline.py`
- Modify: `post_crop_pipeline.py`

**Step 1: Write failing integration tests**

Use a small real Parquet fixture and fake clients to prove:

- completed identities are never downloaded for output, encoded, or uploaded;
- a completed sample image may still be downloaded only when needed to infer policy for pending siblings;
- a fully completed post performs zero download and zero upload;
- `--force` does not bypass the completed-manifest preservation set;
- crop logging records an aggregate completed-manifest skip reason;
- skipped totals include preserved identities.

**Step 2: Verify RED**

Run the selected processing tests and confirm at least one attempted download/upload exposes the missing preservation behavior.

**Step 3: Implement minimal filtering**

Load the preservation set before clients/executors start. For each complete routed post, subtract completed identities before constructing pending downloads. Preserve the existing sample-union behavior for partially pending posts. Keep current route fail-closed and detection validation ordering unchanged.

**Step 4: Verify GREEN and regression**

Run:

```bash
.venv/Scripts/python -m pytest tests/test_post_crop_pipeline.py -q
.venv/Scripts/python -m pytest -q
```

Expected: all tests pass.

### Task 4: Deploy the authoritative old manifest and configuration

**Files:**
- Modify: `docs/pornpics_cut_700w_r2_runbook.md`
- Modify: `docs/plans/2026-07-20-verda-32c-existing-cut-clone-audit.md`
- Modify: remote `/opt/pornpics-cut-700w/config/runtime.env`
- Modify: remote batch launch scripts only if an explicit CLI argument is preferable to env

**Step 1: Record the production contract**

Document:

- authoritative manifest rows: `6,436,400`;
- authoritative SHA-256: `75d4c73b02d69c0713960a0da560df6e08674eb444026868d55a2ed418ce956f`;
- current exact-key overlap: `6,323,252`;
- expected new output keys: `20,712,313`;
- old manifest bypass remains forbidden under `--force`.

**Step 2: Run local verification**

Run relevant Ruff, `py_compile`, full pytest, and `git diff --check`. Commit and push only after fresh success evidence.

**Step 3: Deploy code and manifest**

Deploy the same code commit and the exact old manifest to both nodes. Configure the confirmed path, SHA and rows. Keep split 1/2 sequential on 16C and split 3 on 32C.

**Step 4: Verify remote behavior without production writes**

On both nodes:

- match manifest SHA and size;
- run unit tests and syntax compilation;
- run real-input dry-run and confirm the completed-manifest skip count;
- confirm upload count remains zero;
- confirm no production state/success files and no crop process remain.

**Step 5: Commit the deployment result**

Write the final node mappings, hashes, skip/new counts, dry-run evidence and explicit production-start status to a result document, then commit and push the dedicated branch once.
