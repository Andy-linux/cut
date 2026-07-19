# Verda 32C cut_700w Deployment Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 将 `codex/pornpics-r2-audit` 分支的 cut_700w 裁切管线以可复现、可审计、不会干扰现有 R2 校验服务的方式部署到 Verda `95.133.252.95`，准备接收检测 CSV 与帖子元数据 Parquet 后运行。

**Architecture:** 在 `/opt/pornpics-cut-700w` 下建立独立的应用、虚拟环境、配置、密钥、输入、日志和状态目录。由于目标机不能匿名读取私有 GitHub 仓库，部署使用本地分支生成的 Git bundle，确保目标机检出的提交与已推送分支一致。R2 密钥文件只通过 SCP 放入权限为 `0600` 的远端密钥目录；非敏感运行配置与启动脚本分离，启动时从实际 `R2_BUCKET`/`R2_ENDPOINT` 派生强制确认变量。生产上传固定使用 `cut/{post_id}/{image_index}.webp`，上传成功 JSONL 与断点状态 JSONL 都记录对象键和批次身份。

**Tech Stack:** Python 3.12、Pillow、boto3、pandas/pyarrow、requests、Git bundle、Bash。

---

### Task 1: 固定部署版本和目标边界

**Files:**
- Verify: `post_crop_pipeline.py`
- Verify: `wm_crop_policy.py`
- Verify: `.env.example`

1. 确认本地分支无未提交改动，且与 `origin/codex/pornpics-r2-audit` 指向同一提交。
2. 确认裁切上限为上 9%、下 15%、左右 10%。
3. 确认 WebP 参数为 `quality=90`、`method=0`。
4. 确认目标键为 `cut/{post_id}/{image_index}.webp`，不改变 key 结构。

### Task 2: 建立隔离部署目录

**Remote paths:**
- Create: `/opt/pornpics-cut-700w/app`
- Create: `/opt/pornpics-cut-700w/.venv`
- Create: `/opt/pornpics-cut-700w/config`
- Create: `/opt/pornpics-cut-700w/secrets`
- Create: `/opt/pornpics-cut-700w/input`
- Create: `/opt/pornpics-cut-700w/logs`
- Create: `/opt/pornpics-cut-700w/state`

1. 记录现有 `/opt/pornpics-r2-verification` 服务状态，不修改该目录。
2. 用本地已推送分支生成 Git bundle，并在远端检出精确提交。
3. 创建 Python 3.12 虚拟环境并安装 `requirements.txt`。

### Task 3: 安装 R2 密钥与 32 核运行配置

**Remote files:**
- Create: `/opt/pornpics-cut-700w/secrets/r2.env`
- Create: `/opt/pornpics-cut-700w/config/runtime.env`
- Create: `/opt/pornpics-cut-700w/run.sh`

1. 从 `\\192.168.31.114\hdd1\env\pornpics-cropped-v1-data-access-key.env` 安全复制密钥，设置为 root 所有、权限 `0600`。
2. 运行配置使用 30 个图像处理进程、12 个帖子调度线程、256 个下载线程、256 个上传线程，并设置有界 inflight 和连接池，给系统保留 2 个 CPU 核。
3. 启动脚本从密钥文件派生 `POST_CROP_EXPECTED_R2_BUCKET` 与 `POST_CROP_EXPECTED_R2_ENDPOINT`，固定 `POST_CROP_EXPECTED_R2_PREFIX=cut`，并设置 `ulimit -n 65535`。
4. 配置输入、日志与状态文件的绝对路径；没有正式输入时不启动生产上传。

### Task 4: 无写入预检

**Tests:**
- Test: remote `pytest -q`
- Test: remote `python -m py_compile`
- Test: remote synthetic `--dry-run`
- Test: R2 `head_bucket`

1. 运行仓库测试和语法检查。
2. 用最小合成 CSV/Parquet 执行 dry-run，确认输入合同、裁切配置和目标键。
3. 对新 R2 桶执行只读 `head_bucket`，不上传任何对象。
4. 确认正式输入文件缺失时系统保持待命，不创建生产对象。

### Task 5: 交付运行与审计说明

1. 汇报精确部署提交、运行参数、目标桶、key 规则及远端目录。
2. 给出检测 CSV 与帖子元数据 Parquet 的字段、类型和示例。
3. 说明成功、失败、裁切与断点状态 JSONL 如何记录，以及退出码含义。
4. 正式输入到位后先做小批 canary，再启动全量；全量启动需使用固定的 `POST_CROP_RUN_ID`。
