# AGENTS.md

Guidance for autonomous coding agents operating in this repository.

## 1) Repository summary
- Language: Python 3.
- Core scripts:
  - `wds_r2_pipeline.py` (WebDataset tar -> image process -> R2 upload)
  - `post_crop_pipeline.py` (post-level crop pipeline using detection CSV + metadata parquet)
  - `wm_crop_policy.py` (watermark crop policy inference and plan selection)
- Design document: `wm_crop_plan.md`.
- No package metadata found (`pyproject.toml`, `setup.py`, `requirements*.txt` absent).
- No committed test directory found (`tests/` absent at time of writing).

## 2) Cursor / Copilot instruction files
- Checked locations:
  - `.cursorrules`
  - `.cursor/rules/`
  - `.github/copilot-instructions.md`
- Result: no Cursor/Copilot instruction files present.
- If added later, those files take precedence over this AGENTS.md.

## 3) Environment setup
- Use a local virtual environment.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install pillow pandas requests python-dotenv boto3 botocore tqdm pyarrow pytest ruff mypy
```

- Notes:
  - `pyarrow` is needed for parquet conversion/read paths.
  - R2 operations require valid credentials in environment variables.

## 4) Build / lint / test commands
- There is no formal build system; validate via direct commands.

### 4.1 Fast sanity checks (run after edits)

```bash
python -m py_compile wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
python wds_r2_pipeline.py --help
python post_crop_pipeline.py --help
```

### 4.2 Lint / format / typing

```bash
ruff check .
ruff format .
mypy wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
```

Black fallback:

```bash
python -m pip install black
black wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
```

### 4.3 Tests (single-test command included)
- Current state: no committed tests.
- When tests are introduced, use `pytest` commands below.

```bash
pytest -q
pytest tests/test_wm_crop_policy.py -q
pytest tests/test_wm_crop_policy.py::test_decide_crop_for_image_no_bbox -q
pytest -k "crop_policy and not integration" -q
pytest -x -q
```

### 4.4 Pipeline smoke checks
- Do not run production-scale uploads for routine verification.

```bash
python wds_r2_pipeline.py --input ./input --dry-run
python wds_r2_pipeline.py --to-parquet upload_manifest_example.jsonl
```

- For `post_crop_pipeline.py`, prefer `--help` unless required CSV/parquet/env are ready.

## 5) Runtime config and secrets
- Never hardcode credentials.
- R2 env vars used in this repo:
  - `R2_ACCOUNT_ID`
  - `R2_ACCESS_KEY_ID`
  - `R2_SECRET_ACCESS_KEY`
  - `R2_BUCKET`
  - optional `R2_ENDPOINT`
- Keep secrets in local `.env`; never commit them.
- Treat blank env values as unset.

## 6) Code style guidelines

### 6.1 Imports
- Order: standard library -> third-party -> local modules.
- Separate groups with a single blank line.
- Avoid wildcard imports.
- Prefer explicit symbol imports.
- Use `TYPE_CHECKING` for type-only imports where useful.
- For optional/heavy deps, import lazily inside functions when appropriate.

### 6.2 Formatting and structure
- Follow PEP 8 and existing local style in each file.
- Avoid unrelated mass reformatting.
- Keep functions focused and cohesive.
- Add docstrings for public functions and non-obvious logic.
- Preserve existing bilingual (Chinese/English) documentation style near edited code.

### 6.3 Types
- Add type hints for new/modified public functions.
- Keep return types explicit for non-trivial logic.
- Prefer dataclasses for structured records.
- Use `Literal` for constrained string categories.
- Prefer specific types over broad `Any`.

### 6.4 Naming
- `snake_case`: functions, variables, helpers.
- `PascalCase`: classes/dataclasses.
- `UPPER_SNAKE_CASE`: constants.
- Prefix non-public helpers with `_`.
- Keep domain identifiers stable: `post_id`, `image_index`, `image_id`, `keep_box`, `bboxes`.

### 6.5 Error handling
- Validate CLI inputs early in `parse_args`.
- Use `parser.error(...)` for user-facing argument/config failures.
- In pipelines, isolate per-item failure and continue when safe.
- Apply retry + exponential backoff for transient network/upload issues.
- Log context on failures (`post_id`, `image_index`, `image_id`, `stage`).
- Do not silently swallow exceptions.

### 6.6 Logging and data contracts
- Prefer `logging` over `print` in non-trivial runtime code.
- Keep JSONL logs machine-parseable and append-only.
- Use stable keys and UTC timestamps.
- Extend schemas by adding keys; avoid renaming/removing keys unless requested.

### 6.7 Concurrency and performance
- CPU-bound transforms -> `ProcessPoolExecutor`.
- I/O-bound download/upload -> `ThreadPoolExecutor`.
- Cap in-flight tasks with semaphores or bounded queues.
- Guard shared mutable state with locks.
- Always release semaphores and close executors/clients in `finally` paths.

### 6.8 Image-processing specifics
- Apply EXIF transpose before crop/resize.
- Handle alpha channels before RGB/WebP output.
- Clamp normalized coordinates to `[0, 1]`.
- Respect keep-box hard constraints and minimum output dimensions.
- Keep scoring and threshold behavior deterministic.

## 7) Agent workflow expectations
- Before editing: read affected modules end-to-end.
- While editing: keep scope tight; avoid unrelated refactors.
- After editing: run `py_compile` and relevant lint/tests when available.
- In final notes: report commands run and any checks not run.

## 8) Pitfalls to avoid
- Do not run heavy production upload jobs by default.
- Do not commit `.env`, credentials, or sensitive manifests.
- Do not casually change JSONL field names consumed by downstream tooling.
- Do not retune crop weights/thresholds without rationale and tests.
