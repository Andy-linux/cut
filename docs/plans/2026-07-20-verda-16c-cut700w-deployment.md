# Verda 16C cut_700w Deployment Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 将 `codex/pornpics-r2-audit` 分支的同一套 cut_700w 管线安全部署到 Verda `86.38.238.33`，使用相同 R2 目标和对象键合同，并按 16 核资源调整并发。

**Architecture:** 在 `/opt/pornpics-cut-700w` 下建立与 32 核节点一致的隔离目录结构，通过本地已推送分支生成 Git bundle，在无法匿名克隆私有 GitHub 仓库的远端检出精确提交。凭据继续使用白名单 Python 启动器解析，生产目标确认值从实际 R2 环境派生；正式输入缺失时保持安全待命。

**Tech Stack:** Python 3.12、Pillow、boto3、pandas/pyarrow、requests、Git bundle、Bash。

---

### Task 1: 固定分支和机器边界

**Files:**
- Verify: `post_crop_pipeline.py`
- Verify: `wm_crop_policy.py`
- Verify: `verda_cut_launcher.py`

1. 确认本地与 GitHub `codex/pornpics-r2-audit` 指向同一提交。
2. 只读确认目标机 CPU、内存、磁盘、Python、Git 和现有服务。
3. 确认 `/opt/pornpics-cut-700w` 尚不存在，避免覆盖未知部署。

### Task 2: 隔离部署精确提交

**Remote paths:**
- Create: `/opt/pornpics-cut-700w/app`
- Create: `/opt/pornpics-cut-700w/.venv`
- Create: `/opt/pornpics-cut-700w/config`
- Create: `/opt/pornpics-cut-700w/secrets`
- Create: `/opt/pornpics-cut-700w/input`
- Create: `/opt/pornpics-cut-700w/logs`
- Create: `/opt/pornpics-cut-700w/state`

1. 生成并验证包含专用分支完整历史的 Git bundle。
2. 在远端检出精确提交并记录 deployed commit。
3. 创建 Python 3.12 虚拟环境，安装运行依赖和 pytest。

### Task 3: 安装同一 R2 目标和 16 核配置

**Remote files:**
- Create: `/opt/pornpics-cut-700w/secrets/r2.env`
- Create: `/opt/pornpics-cut-700w/config/runtime.env`
- Create: `/opt/pornpics-cut-700w/run.sh`

1. 从 `\\192.168.31.114\hdd1\env\pornpics-cropped-v1-data-access-key.env` 复制凭据，权限设置为 `0600 root:root`。
2. 固定裁切上限上 9%、下 15%、左右 10%，WebP `quality=90, method=0`，对象前缀 `cut`。
3. 设置 post workers 8、download workers 192、process workers 14、upload workers 192，并使用全局 inflight 背压。
4. 将默认 `POST_CROP_RUN_ID` 留空，确保输入与批次 ID 未确认时不能生产上传。

### Task 4: 无写入验证

**Tests:**
- Test: remote `pytest -q`
- Test: remote `python -m py_compile`
- Test: remote `run.sh --help`
- Test: remote synthetic `--dry-run`
- Test: R2 `head_bucket`

1. 执行完整远端测试和 Python 语法检查。
2. 运行无 stderr 的 `--help`，确认混合凭据解析没有告警。
3. 用合成 CSV/Parquet 执行 1-post dry-run，确认实际并发和处理合同。
4. 只读检查目标 R2 桶，不执行任何对象上传。
5. 确认正式输入、状态、成功日志和裁切生产进程均不存在。

### Task 5: 记录和最终对齐

1. 写入第二台机器的部署结果、配置、输入格式、运行方式和上传完成语义。
2. 推送部署结果到专用 GitHub 分支。
3. 用最终 Git bundle 将远端快进到结果记录提交。
4. 再次核对本地、GitHub 与远端提交一致。
