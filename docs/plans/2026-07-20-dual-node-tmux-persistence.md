# Dual-node cut_700w tmux Persistence Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 在 32 核和 16 核两台 cut_700w 节点上建立可跨 SSH 断连保留的 `tmux` 会话，为后续长时间裁切上传提供稳定运行入口。

**Architecture:** 每台机器使用 root 用户的独立 `cut700w` tmux session，工作目录固定为 `/opt/pornpics-cut-700w`，开启 `remain-on-exit` 并保留足够 scrollback。正式输入和稳定 `run-id` 未提供时仅启动待命 shell，不运行生产管线；输入到位后在同一会话中执行 `/opt/pornpics-cut-700w/run.sh`。

**Tech Stack:** tmux 3.4、Bash、SSH、Python 3.12。

---

### Task 1: 核对前置状态

**Remote files:**
- Verify: `/opt/pornpics-cut-700w/config/runtime.env`
- Verify: `/opt/pornpics-cut-700w/input/watermark_detection.csv`
- Verify: `/opt/pornpics-cut-700w/input/post_metadata.parquet`

1. 在 `95.133.252.95` 和 `86.38.238.33` 检查 tmux 版本和已有 session。
2. 确认正式输入缺失且 `POST_CROP_RUN_ID` 为空。
3. 确认当前没有 `post_crop_pipeline.py` 生产进程。

### Task 2: 创建持久待命会话

**Remote state:**
- Create: root tmux session `cut700w`

1. 若 `cut700w` 不存在，则在 `/opt/pornpics-cut-700w` 创建 detached session。
2. 设置 `remain-on-exit=on`，使裁切命令退出后 pane 仍保留退出状态和输出。
3. 设置 `history-limit=200000`，便于检查长任务输出。
4. 为 pane 设置可识别标题，并显示节点、部署提交和待命提示。

### Task 3: 验证 SSH 断连持久性

1. 在首次 SSH 命令结束后重新建立独立 SSH 连接。
2. 使用 `tmux has-session -t cut700w` 验证 session 仍存在。
3. 核对 pane 工作目录为 `/opt/pornpics-cut-700w`、pane 当前命令为 Bash、`remain-on-exit` 已开启。
4. 再次确认没有裁切生产进程和 R2 上传状态文件。

### Task 4: 记录与同步

1. 写入两台机器的 session 状态、attach/detach 和生产启动命令。
2. 推送记录到 `codex/pornpics-r2-audit`。
3. 通过 Git bundle 将最终文档提交同步到两台部署目录。
4. 最终核对本地、GitHub 和两台机器的提交。
