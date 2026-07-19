# 双节点 cut_700w tmux 持久化部署记录

## 节点

| 节点 | 地址 | tmux | session | 工作目录 |
|---|---|---|---|---|
| 32C | `95.133.252.95` | 3.4 | `cut700w` | `/opt/pornpics-cut-700w` |
| 16C | `86.38.238.33` | 3.4 | `cut700w` | `/opt/pornpics-cut-700w` |

两台机器原本均已安装 tmux，无需额外安装系统包。部署创建了 root 用户的 detached `cut700w` session。

## 会话配置

- pane 当前命令：Bash。
- pane 标题：分别为 `cut700w-32c`、`cut700w-16c`。
- `remain-on-exit=on`。
- `history-limit=200000`。
- 已通过新的独立 SSH 连接执行 `tmux has-session -t cut700w`，确认 session 跨 SSH 断连保留。
- 正式 CSV/Parquet 尚不存在，`POST_CROP_RUN_ID` 为空，因此没有启动生产管线。
- 两台机器均无 `post_crop_pipeline.py` 进程、正式 success JSONL 或上传 state JSONL。

## 使用方法

连接节点后进入会话：

```bash
tmux attach -t cut700w
```

从会话退出但保留任务：

```text
Ctrl-b，然后按 d
```

查看状态：

```bash
tmux list-sessions
tmux list-panes -t cut700w \
  -F 'dead=#{pane_dead} command=#{pane_current_command} path=#{pane_current_path}'
```

输入文件放好后，在 tmux 会话里先运行 canary：

```bash
/opt/pornpics-cut-700w/run.sh \
  --run-id pornpics-cropped-v1-YYYYMMDD-v1 \
  --max-posts 100
```

确认后使用相同 `run-id` 去掉 `--max-posts` 运行全量：

```bash
/opt/pornpics-cut-700w/run.sh \
  --run-id pornpics-cropped-v1-YYYYMMDD-v1
```

SSH 断开不会终止 tmux 中的裁切进程。tmux 本身不跨主机重启恢复；如果需要机器重启后自动恢复并启动管线，应另行部署 systemd 服务，并明确输入批次和稳定 `run-id`。
