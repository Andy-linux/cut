# watermark-crop-pipeline

一个用于图片水印裁切与上传的 Python 脚本集合，核心是“按 post 统一推断裁切策略，再批量处理图片”。

## 主要脚本

- `prepare_post_crop_routes.py`：从最终 inventory 生成按 post/image index 排序的逐图实际 R2 URL 清单。
- `post_crop_pipeline.py`：主流程脚本（检测结果 + 逐图 R2 路由 -> 下载 -> 裁切 -> 上传 R2）。
- `wm_crop_policy.py`：裁切策略模块（post 级策略推断、单图裁切规划）。
- `wds_r2_pipeline.py`：**参考脚本**，用于 WebDataset tar 到 R2 的处理链路示例，不作为当前主裁切流程入口。

## 快速开始

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install pillow pandas requests python-dotenv boto3 botocore tqdm pyarrow duckdb
```

## cut_700w 策略

`post_crop_pipeline.py` 固定使用 `cut_700w` 预设：上 9%、下 15%、左 10%、右 10%。只读取每个 post 的 0/1 号检测图，先分别求裁切方案，再按方向取两张样本在 1536 规范空间里的较大裁切像素，最后投影到同 post 的全部图片。检测取信、候选搜索、方向顺序和置信度公式没有改动。

WebP 输出固定使用 `quality=90, method=0`，优先提高 8/16 核批量机器的编码吞吐。编码参数纳入 run fingerprint，不会与旧 `method=6` 状态混用。

## 环境变量（R2）

在 `.env` 中配置：

- `R2_ACCOUNT_ID`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_BUCKET`
- `R2_ENDPOINT`（可选）
- `POST_CROP_RUN_ID`（非 dry-run 必填；每个逻辑输入批次唯一且稳定）
- `POST_CROP_IMAGE_ROUTES_PARQUET`（推荐；最终逐图实际 R2 URL 清单）
- `POST_CROP_EXPECTED_R2_ENDPOINT`（非 dry-run 必填）
- `POST_CROP_EXPECTED_R2_BUCKET`（非 dry-run 必填）
- `POST_CROP_UPLOAD_KEY_PREFIX=cut`
- `POST_CROP_EXPECTED_R2_PREFIX=cut`（非 dry-run 必填）

实际 endpoint、bucket、prefix 必须与三项独立确认值完全一致，否则在任何下载或上传开始前退出。对象 key 固定为 `cut/{post_id}/{image_index}.webp`；不允许空前缀、首尾斜杠、反斜杠、`.`/`..` 路径段或带路径分隔符的 `post_id`。检测 CSV 的布尔值、bbox 结构和 `has_watermark`/bbox 对应关系也会严格预检，坏行不会再静默按“无水印”处理。

## 使用方式

先看帮助：

```bash
python post_crop_pipeline.py --help
```

先从最终 inventory 生成不可变逐图路由清单：

```bash
python prepare_post_crop_routes.py \
  --source /path/to/pornpics_full_metadata_inventory_20260715/image_actual_r2_url.parquet \
  --output input/pornpics_post_image_routes_20260715.parquet \
  --manifest input/pornpics_post_image_routes_20260715.manifest.json
```

新路由模式示例（先 dry-run）：

```bash
python post_crop_pipeline.py \
  --csv-path /path/to/detection.csv \
  --image-routes-parquet input/pornpics_post_image_routes_20260715.parquet \
  --dry-run
```

候选 post 来自检测 CSV；程序在任何下载前要求这些 post 全部出现在路由清单。
一个 post 的每张 canonical 图片按清单内 `source_url` 下载，允许同一 post 混用
不同桶和非连续原始 index。任一图片没有已确认 HTTP 200 URL 时，该 post 本轮
零下载、零上传。输出 key 始终为 `cut/{post_id}/{原始 image_index}.webp`。
旧 `metadata parquet + base URL template` 入口仍保留兼容，但不用于本批多桶数据。

`--dry-run` 不下载、不裁切、不上传，也不复用历史状态；它会完成输入加载、目标/key 预检并打印运行规模。生产运行前请按 [PornPics cut_700w R2 runbook](docs/pornpics_cut_700w_r2_runbook.md) 先做小批 canary。

## 续跑状态

新版状态按“endpoint/account + bucket + 当前 run 指纹 + 完整 object key”去重，避免换桶、换前缀或换输入批次后把旧记录误当成已上传。run 指纹绑定 `POST_CROP_RUN_ID`、检测文件身份、逐图路由清单（或 legacy metadata/下载模板）、裁切策略与输出编码配置；新的逻辑批次必须使用新的 run ID。旧版状态缺少目标或 run 身份，默认忽略并重传；只有在人工核验其确实属于当前目标和当前批次后，才可显式使用 `--adopt-legacy-state`。`--force` 与 `--adopt-legacy-state` 互斥。

未裁切且源文件已经是无旋转 EXIF 的 WebP 时直接复用原字节；JPEG 等其他格式会转码为 WebP，保证 `.webp` key、`image/webp` Content-Type 与真实字节一致。

进程退出码为：`0` 全部成功、`1` 参数/输入/目标预检失败、`2` 运行中至少一张图片失败。检测为有水印并参与推断的 0/1 策略样本只要有一张下载或解码失败，该 post 本轮就零上传，避免用残缺样本推断整组裁切。

## 常用校验

```bash
python -m py_compile prepare_post_crop_routes.py wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
python -m pytest -q
python post_crop_pipeline.py --help
python wds_r2_pipeline.py --help
```

## cut 对象克隆到新 R2

`r2_clone_pipeline.py` 按 `completed_cut_manifest.parquet` 的 `new_r2_key`，把
`https://pornstar-data.mikolab.bid/{new_r2_key}` 原字节克隆到新桶的相同 key。
图片只经过受限内存，不写临时图片文件，也不删除源数据。

每个完成对象在 SQLite 状态库中记录 `r2_base_url`、`r2_url`、`r2_sha256`、
清单/实际字节数、`source_size_mismatch`、Content-MD5、ETag、GET/PUT/HEAD
尝试次数和完成状态。清单 `bytes` 是审计基线；当前源响应的声明长度必须与
实际 body 一致，但源对象发生稳定变更时不会因历史长度不同而漏克隆。R2 URL 从
boto3/botocore 实际生成的请求地址解析并去掉签名参数，不使用 `s3://` URI。

先执行 dry-run：

```bash
python r2_clone_pipeline.py \
  --manifest /path/completed_cut_manifest.parquet \
  --env-file /secure/path/pornpics-cropped-v1.env \
  --state-db /path/state/clone.sqlite \
  --run-id pornpics-cut-clone-YYYYMMDD-v1 \
  --expected-bucket pornpics-cropped-v1 \
  --dry-run
```

真实运行默认从并发 8 起步，并按错误率逐级抬升，自动上限为 128。
生产写入还必须显式传入 `--expected-manifest-sha256`、
`--expected-manifest-rows`、`--expected-source-base-url` 和 `--confirm-write`；
状态身份绑定 endpoint/account/bucket/key。上传使用 `If-None-Match: *` 条件 PUT：
目标已有同 key 时只做 HEAD 核验，长度和 SHA-256 metadata 一致才记为
`skipped_existing`，否则失败关闭，绝不静默覆盖。运行计数与心跳会周期性写入
SQLite；可捕获的应用异常会写失败摘要。进程级强制中断可能保留 `running`
状态，但可由最后心跳识别，续跑仍从已持久化对象恢复。

`r2_clone_finalize.py` 用于全量完成后的独立终审：它要求 run 状态为
`complete` 且成功对象恰好等于预期行数，导出包含 URL/SHA/状态的最终 Parquet，
遍历目标 R2 的完整 `cut/` 列表对账对象数与总字节，再认证回读固定样本。
`r2_clone_finalize_watch.sh` 可以等待正式 runner 的 `full.exit=0` 后自动执行该终审；
终审不会把图片写入磁盘。

## 说明

- 产物与运行日志通常是本地运行态文件，不建议提交到仓库。
- 不要在未验证参数和凭据前直接跑生产规模上传任务。
