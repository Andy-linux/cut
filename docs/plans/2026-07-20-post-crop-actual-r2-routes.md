# Post Crop Actual R2 Routes Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 让 post 裁切管线逐图使用 `pornpics_full_metadata_inventory_20260715/image_actual_r2_url.parquet` 的最终 HTTP 200 R2 URL，并继续把结果统一写入 `cut/{post_id}/{原始 image_index}.webp`。

**Architecture:** 新增一个只读清单准备脚本，把权威的一图一行 R2 表裁成最小字段、按 `(post_id, image_index)` 排序的不可变路由 Parquet，并生成对账 JSON。裁切管线新增路由清单模式，按 post 流式读取显式图片索引和 URL，避免把 2760 万 URL 全部常驻 Python 内存；现有 metadata + URL template 模式保留为兼容入口。任一 post 缺少实际 URL、清单重复/乱序或检测 post 不在清单时 fail closed，不允许部分上传。

**Tech Stack:** Python 3、PyArrow、DuckDB（仅准备脚本）、pytest、现有 post 裁切并发管线。

---

### Task 1: 固定最终 R2 路由清单契约

**Files:**
- Create: `prepare_post_crop_routes.py`
- Create: `tests/test_prepare_post_crop_routes.py`
- Modify: `requirements.txt`

**Step 1: Write the failing tests**

测试小型 `image_actual_r2_url.parquet`：

- 输出只保留 `post_id/image_index/image_name/source_url/source_location/source_status/source_is_valid/source_http_status`。
- 输出按数字 post ID、原始 image index 排序。
- 多桶 URL 原样保留。
- URL 缺失行不丢弃，供下游整 post 隔离。
- 重复 `(post_id,image_index)`、非 HTTP 200 有 URL、覆盖既有输出均失败。
- sidecar JSON 对账总图片、可用图片、完整 post、缺 URL post。

**Step 2: Run tests to verify RED**

Run: `python -m pytest tests/test_prepare_post_crop_routes.py -q`

Expected: FAIL，因为准备模块尚不存在。

**Step 3: Implement the minimal preparation script**

使用 DuckDB 对权威 Parquet 做投影、校验和外部排序后 `COPY` 为 ZSTD Parquet；输出采用临时文件和原子改名。

**Step 4: Run tests to verify GREEN**

Run: `python -m pytest tests/test_prepare_post_crop_routes.py -q`

Expected: PASS。

### Task 2: 为裁切管线增加显式逐图路由模式

**Files:**
- Modify: `post_crop_pipeline.py`
- Modify: `tests/test_post_crop_pipeline.py`

**Step 1: Write failing loader tests**

覆盖：

- 路由 Parquet 按 post 流式分组。
- 非连续原始 index（如 0/2）被保留。
- 一个 post 可混用多个域名。
- URL 缺失被标记为不完整，不会退回固定模板。
- 重复 index、乱序或缺少必要列直接失败。

**Step 2: Run loader tests to verify RED**

Run: `python -m pytest tests/test_post_crop_pipeline.py -k "image_routes" -q`

Expected: FAIL，因为路由 API 尚不存在。

**Step 3: Implement route dataclasses and streaming reader**

新增 `ImageRoute`、`PostImageRoutes`、`iter_post_image_routes()` 和只读 post 覆盖预检；PyArrow 逐批读取，不把全量 URL 字典常驻内存。

**Step 4: Run loader tests to verify GREEN**

Run: `python -m pytest tests/test_post_crop_pipeline.py -k "image_routes" -q`

Expected: PASS。

### Task 3: 将显式 URL 接入下载、裁切和上传流程

**Files:**
- Modify: `post_crop_pipeline.py`
- Modify: `tests/test_post_crop_pipeline.py`

**Step 1: Write failing integration tests**

验证一个 post 的图片分别从 pornstar/channel/bbls URL 下载，但上传 key 始终为：

```text
cut/{post_id}/{原始 image_index}.webp
```

同时验证：

- 路由清单模式不要求 metadata 或 base URL template。
- 清单缺 post 时在任何下载前整批预检失败。
- post 内任一 URL 缺失时该 post 零下载、零上传并记录失败。
- 原始非连续 index 不会被重编号。

**Step 2: Run integration tests to verify RED**

Run: `python -m pytest tests/test_post_crop_pipeline.py -k "explicit_route or route_manifest" -q`

Expected: FAIL。

**Step 3: Implement minimal pipeline integration**

- CLI 新增 `--image-routes-parquet` / `POST_CROP_IMAGE_ROUTES_PARQUET`。
- 输入条件改为“路由 Parquet”或“legacy metadata + URL template”二选一。
- run 指纹绑定路由 Parquet 文件身份并升级指纹版本。
- 新模式候选 post 仍来自检测 CSV，与路由清单做全覆盖预检。
- 下载使用 `source_url`；处理和上传使用原始 `image_index`。
- legacy 模式保持原行为。

**Step 4: Run integration and full tests**

Run: `python -m pytest tests/test_post_crop_pipeline.py -q`

Run: `python -m pytest -q`

Expected: PASS。

### Task 4: 更新运行配置和生产手册

**Files:**
- Modify: `.env.example`
- Modify: `docs/pornpics_cut_700w_r2_runbook.md`
- Modify: `README.md`

**Step 1: Document the new source contract**

说明：

- 权威输入是准备脚本产出的排序路由 Parquet。
- `metadata + base URL` 仅为 legacy 模式。
- 完整 post 名单由“检测 CSV post 集合”与“路由清单覆盖集合”共同确定。
- 缺 URL post 零上传。
- key 永远使用原始 image index，不使用原始扩展名。

**Step 2: Document preparation and launch commands**

给出本地准备、上传输入、dry-run、canary 和全量启动命令。

### Task 5: 生成真实路由清单并验证

**Files:**
- Create locally (Git ignored): `input/pornpics_post_image_routes_20260715.parquet`
- Create locally (Git ignored): `input/pornpics_post_image_routes_20260715.manifest.json`
- Create: `docs/plans/2026-07-20-post-crop-actual-r2-routes-result.md`

**Step 1: Run the preparation script**

输入：

`F:\mikomiko\2.5数据收集\pornpics二次探索\out\pornpics_full_metadata_inventory_20260715\image_actual_r2_url.parquet`

**Step 2: Independently reconcile**

验证 27,606,303 个 identity、27,603,355 个实际 URL、2,948 个缺 URL图片、974 个缺 URL post；输出 identity 唯一、URL 均与源表一致。

**Step 3: Run final verification**

Run: `python -m py_compile prepare_post_crop_routes.py post_crop_pipeline.py`

Run: `python post_crop_pipeline.py --help`

Run: `python -m pytest -q`

Run: `git diff --check`

**Step 4: Commit and push**

只提交代码、测试和文档，不提交大型输入 Parquet；推送到 `codex/pornpics-r2-audit`。
