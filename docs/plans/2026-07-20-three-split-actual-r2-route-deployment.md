# Three-split Actual R2 Route Deployment Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 将逐图实际 R2 URL 路由版裁切管线和三批完整检测输入部署到两台 Verda 节点，按 split 1+2 使用 16C、split 3 使用 32C，并在不上传生产对象的前提下证明输入可启动且规模/缺失符合预期。

**Architecture:** 两台机器共享同一份只读 `pornpics_post_image_routes_20260715.parquet`；各 split 保存在独立批次目录，避免使用旧 `current_deployment` 单域子集。运行时通过显式 CLI 参数绑定检测 CSV、共享逐图路由、批次专用 run ID 和批次专用日志/状态；16C 上 split 1、2 顺序运行，32C 上 split 3 独立运行，避免同节点并发争用 CPU 或跨进程混写 JSONL。

**Tech Stack:** Python 3.12、PyArrow/Parquet、Pandas、Pillow、boto3、tmux、Git bundle、SCP。

---

### Task 1: 固定代码和输入合同

**Files:**
- Verify: `post_crop_pipeline.py`
- Verify: `prepare_post_crop_routes.py`
- Verify: `.env.example`
- Verify: `input/pornpics_post_image_routes_20260715.manifest.json`

1. 确认本地与 GitHub 分支指向 `37398c8eb3747d1e8578b4d3b08121463c929619` 或其仅含部署记录的后续提交。
2. 确认显式路由模式优先于 legacy metadata/URL 模板。
3. 确认上传 key 保留原始非连续 `image_index`。
4. 校验共享路由文件 SHA-256、大小、schema 和 manifest counts。

### Task 2: 审计三批数据质量

**Local inputs:**
- Read: `split_1_first_batch_hits/watermark_detection.csv`
- Read: `split_2_multilingual_pornstars/watermark_detection.csv`
- Read: `split_3_remaining/watermark_detection.csv`
- Read: `input/pornpics_post_image_routes_20260715.parquet`

1. 检查检测 CSV 必需列、custom_id 可解析率、post 唯一数和重复/冲突。
2. 检查三批 post 是否互斥，合计数是否与输入说明一致。
3. 以 `(post_id,image_index)` 为路由 grain，统计每批图片总数、HTTP 200 可用数、缺 URL 图片数和受影响 post。
4. 计算三批可处理图片合计，并与约 2,000 万预期比较。
5. 将结果按 completeness、uniqueness、validity、integrity 和 volume 解释风险。

### Task 3: 部署最新代码

**Remote roots:**
- Update: `root@95.133.252.95:/opt/pornpics-cut-700w/app`
- Update: `root@86.38.238.33:/opt/pornpics-cut-700w/app`

1. 运行本地完整测试、Ruff 和语法编译。
2. 创建完整 Git bundle，分别在两台机器执行 fast-forward。
3. 更新远端 Python 依赖。
4. 运行远端完整测试和语法编译。

### Task 4: 传输共享路由和分批输入

**Remote files:**
- Create on both: `/opt/pornpics-cut-700w/input/shared/pornpics_post_image_routes_20260715.parquet`
- Create on both: `/opt/pornpics-cut-700w/input/shared/pornpics_post_image_routes_20260715.manifest.json`
- Create on 16C: `/opt/pornpics-cut-700w/input/batches/split_1_first_batch_hits/{watermark_detection.csv,post_ids.txt}`
- Create on 16C: `/opt/pornpics-cut-700w/input/batches/split_2_multilingual_pornstars/{watermark_detection.csv,post_ids.txt}`
- Create on 32C: `/opt/pornpics-cut-700w/input/batches/split_3_remaining/{watermark_detection.csv,post_ids.txt}`

1. 创建权限为 `0750` 的 shared 和 batch 目录。
2. 通过 SCP 传输外层完整 CSV/post_ids 和共享逐图路由，不传旧 `current_deployment`。
3. 对每个远端文件核对字节数和 SHA-256。
4. 在两台 `runtime.env` 增加 `POST_CROP_IMAGE_ROUTES_PARQUET`。

### Task 5: 配置可复现批次命令

1. split 1、2、3 分别使用独立 run ID。
2. 每批使用独立 state、success、failed 和 crop JSONL。
3. 16C 的 split 1 和 split 2 顺序执行，不并行运行。
4. tmux session 继续使用通用名称 `cut`；正式启动前保持 Bash 待命。

### Task 6: 无上传验收

1. 每批以真实 CSV、真实共享路由执行 `--dry-run --max-posts 1`。
2. 确认路由覆盖预检通过、逐图路由模式生效、并发档与节点资源一致。
3. 确认 dry-run 上传计数为 0。
4. 确认没有生产 `post_crop_pipeline.py` 进程、state 或 success JSONL。
5. 写入部署结果并推送，最后同步记录提交到两台节点。
