# Four-Node Sequential Crop Deployment Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 在四台 Verda 节点上以互斥分片依次完成 split 1、split 2、split 3，并保留所有已完成对象、上传状态、裁切日志和阶段元数据。

**Architecture:** 先优雅停止当前 split 3，并把旧完成清单与当前 split 1/split 3 uploaded state 合并为冻结的 active completed manifest。按每个 post 的剩余图片数和四机处理能力做确定性加权分片，每台只处理自己的 post；32C 节点通过专用 SSH 协调密钥启动各阶段，并且只有上一阶段四个分片均返回 0 或 2 时才启动下一阶段。

**Tech Stack:** Python 3.12、PyArrow、CSV/Parquet/JSONL、Bash、tmux、SSH、R2 S3 API。

---

### Task 1: 冻结当前生产状态

**Files:**
- Read: `/opt/pornpics-cut-700w/state/split_1_first_batch_hits_uploaded_state.jsonl`
- Read: `/opt/pornpics-cut-700w/state/split_3_remaining_uploaded_state.jsonl`
- Create: `/opt/pornpics-cut-700w/state/pre_four_node_transition/`

**Step 1: 优雅停止 split 3**

向 32C 的主 Python 进程发送 `SIGINT`，等待进程池排空、JSONL flush、supervisor 写入 metadata 和 exit code；不得发送 `SIGKILL`。

**Step 2: 保持 split 1 运行到分片准备完成**

继续利用 16C 产能；在 active manifest 合并前才优雅停止，缩短停机窗口。

**Step 3: 归档状态**

复制两批 metadata、state、success、failed、crop 和 run log 到
`state/pre_four_node_transition/`，记录 SHA-256、行数和 UTC 截止时间。

**Step 4: 验证**

确认裁切主进程退出、没有 orphan worker、state 与 success 日志停止增长，
且旧 `6,436,400` key 保护清单仍保持原 SHA。

### Task 2: 编写确定性四机分片工具

**Files:**
- Create: `prepare_weighted_crop_shards.py`
- Test: `tests/test_prepare_weighted_crop_shards.py`

**Step 1: 写失败测试**

覆盖以下合约：

- 同一个 post 的全部检测行只能进入一个 shard。
- 四个 shard 的 post 并集等于输入，交集为空。
- 权重相同时使用稳定节点顺序打破平局。
- 负载使用逐图路由数减去 active completed manifest 中的 key 数。
- 输出保留原 CSV 表头、原行内容和非连续 image index。
- manifest 记录输入/输出 SHA、post 数、检测行数、预计剩余图片数和节点权重。

**Step 2: 运行测试并确认失败**

Run: `.venv/Scripts/python -m pytest tests/test_prepare_weighted_crop_shards.py -q`

Expected: FAIL，因为分片工具尚不存在。

**Step 3: 实现最小工具**

使用 PyArrow 批量读取 routes/manifest，用 `(post_id,image_index)` 计算剩余量，
再以“当前分配剩余图片数 / 节点权重”最小为准做确定性 greedy 分配。

CLI：

```text
--detection-csv
--post-ids
--image-routes-parquet
--completed-manifest-parquet
--output-dir
--node node32=159
--node node16=82
--node node8a=40
--node node8b=40
```

**Step 4: 运行聚焦测试**

Run: `.venv/Scripts/python -m pytest tests/test_prepare_weighted_crop_shards.py -q`

Expected: PASS。

**Step 5: 运行现有测试和静态检查**

Run:

```text
.venv/Scripts/python -m pytest -q
.venv/Scripts/python -m ruff check prepare_weighted_crop_shards.py tests/test_prepare_weighted_crop_shards.py
```

Expected: 全部通过。

**Step 6: 提交**

```text
git add prepare_weighted_crop_shards.py tests/test_prepare_weighted_crop_shards.py
git commit -m "feat: prepare weighted crop shards"
```

### Task 3: 构建 active completed manifest

**Files:**
- Create on 32C: `/opt/pornpics-cut-700w/input/shared/active_completed_manifest.parquet`
- Create on 32C: `/opt/pornpics-cut-700w/input/shared/active_completed_manifest.json`

**Step 1: 停止 split 1**

优雅发送 `SIGINT`，等待上传队列、state logger 和 supervisor 完成落盘。

**Step 2: 收集当前 state**

把 16C 的 split 1 state 安全传到 32C；使用 32C 本地 split 3 state。

**Step 3: 合并和去重**

合并旧 `completed_cut_manifest.parquet` 与两份 state 的
`post_id/image_index/upload_key`，输出列固定为
`post_id,image_index,new_r2_key`；发现 identity/key 冲突立即失败。

**Step 4: 独立验证**

核对行数、唯一 identity、唯一 key、`cut/{post_id}/{image_index}.webp`
格式和 SHA-256，并用生产 loader 完整加载一次。

### Task 4: 生成三批四机互斥输入

**Files:**
- Create on 32C: `/opt/pornpics-cut-700w/input/four_node_shards/<split>/<node>/watermark_detection.csv`
- Create on 32C: `/opt/pornpics-cut-700w/input/four_node_shards/<split>/<node>/post_ids.txt`
- Create on 32C: `/opt/pornpics-cut-700w/input/four_node_shards/<split>/manifest.json`

**Step 1: 汇集三批完整输入**

从 16C 传输 split 1 外层完整输入到 32C；split 2/split 3 使用 32C 已部署的完整输入。

**Step 2: 分别生成四机分片**

节点权重初始使用 `node32=159,node16=82,node8a=40,node8b=40`。

**Step 3: 验证集合**

每批验证 post 并集等于完整输入、任意 shard 交集为 0、检测 CSV distinct post
等于对应 post_ids、每个 shard 路由覆盖完整。

**Step 4: 验证工作量**

记录每台预计剩余图片数和按权重计算的预计秒数；最大/最小预计秒数偏差目标小于 1%。

### Task 5: 部署两台新 8C 节点

**Files:**
- Create: `/opt/pornpics-cut-700w/app`
- Create: `/opt/pornpics-cut-700w/{bin,config,input,logs,secrets,state}`

**Step 1: 安装运行依赖**

安装 Python 3.12 venv、git、jq、tmux 及 requirements。

**Step 2: 部署代码**

检出 `codex/pornpics-r2-audit` 的已验证提交，记录 commit SHA。

**Step 3: 安全复制配置**

从现有 32C 节点复制 R2 env、routes 和 active manifest；凭据权限设为 600，
manifest 设为只读。

**Step 4: 设置 8C 并发**

初始参数：

```text
post/download/process/upload = 8/192/7/192
download/upload inflight = 768
HTTP/R2 pool = 384
WebP quality=90, method=0
```

**Step 5: 预检**

运行语法编译、manifest loader、目标 bucket/prefix 确认和一个 dry-run post；
不在预检中上传生产对象。

### Task 6: 部署四机阶段 supervisor 与协调器

**Files:**
- Create on all nodes: `/opt/pornpics-cut-700w/bin/run_shard.sh`
- Create on all nodes: `/opt/pornpics-cut-700w/bin/supervise_shard.sh`
- Create on 32C: `/opt/pornpics-cut-700w/bin/four_node_coordinator.sh`

**Step 1: 建立专用协调 SSH key**

只在 32C 生成专用 ed25519 key，把公钥加入其余三台的
`authorized_keys`；不复制用户私钥。

**Step 2: 部署幂等 supervisor**

每个 `<split>_<node>` 使用独立 lock、run ID、state、日志、metadata 和 exit code。
启动时删除自身旧临时退出文件，但保留 uploaded state。

**Step 3: 部署严格阶段屏障**

协调器依次启动 split 1 四个 shard，等待四个 exit code；全部为 0/2 后才启动
split 2，随后同样启动 split 3。任一非预期退出立即停止阶段推进并写 coordinator
metadata。

**Step 4: tmux 持久化**

四台会话均命名为 `cut`；32C 额外运行 `cut:coordinator`。

### Task 7: 正式启动与速率调优

**Files:**
- Update on each node: `/opt/pornpics-cut-700w/config/runtime.env`
- Update on 32C: `/opt/pornpics-cut-700w/state/four_node_coordinator.json`

**Step 1: 启动 split 1**

由协调器同时启动四个互斥 shard。

**Step 2: 采样 10 分钟**

每 30 秒采样 success 增量、CPU、内存、下载/上传流量、错误率和 inflight 停滞。

**Step 3: 调优两台 8C**

在 CPU、内存、网络和错误率允许时逐步提高 download/upload/post 并发；
process worker 不超过物理 CPU 核数附近，避免 WebP 进程争抢。

**Step 4: 固化参数**

连续三个采样窗口吞吐不再提升或错误率上升时回退到上一档，并更新 metadata。

### Task 8: 最终审计和记录

**Files:**
- Modify: `docs/plans/2026-07-20-verda-32c-existing-cut-clone-audit.md`
- Create: `docs/plans/2026-07-20-four-node-sequential-crop-deployment-result.md`

**Step 1: 核对运行状态**

确认四台 tmux、主进程、heartbeat、state/success/crop/failed 日志持续增长。

**Step 2: 核对防重复**

确认所有 shard metadata 使用同一 active manifest SHA/rows，输出 key 前缀仅为
`cut/`，四个 shard post 集合互斥。

**Step 3: 核对顺序**

确认 split 2/split 3 尚未启动，coordinator 当前 phase 为 split 1。

**Step 4: 提交并推送**

```text
git add docs/plans
git commit -m "docs: record four-node crop deployment"
git push origin codex/pornpics-r2-audit
```
