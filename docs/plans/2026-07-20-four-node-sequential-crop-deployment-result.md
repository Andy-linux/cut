# 四节点顺序裁切部署与速率调优记录

日期：2026-07-20

状态：生产运行中，当前阶段为 `split_1_first_batch_hits`。协调器只会在四个
split1 分片均以退出码 0 或 2 安全结束后启动 split2，之后同理启动 split3。

## 不可变生产约束

- 输出桶：`pornpics-cropped-v1`
- 输出 key：`cut/{post_id}/{原始 image_index}.webp`
- 裁切上限：上 9%、下 15%、左 10%、右 10%
- WebP：quality=90、method=0
- 逐图路由：`pornpics_post_image_routes_20260715.parquet`
- 旧完成清单：`active_completed_manifest_v2.parquet`
- 旧完成清单行数：7,234,690
- 旧完成清单 SHA-256：
  `494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208`
- 本轮独立状态、成功、失败、裁切日志均使用 `_v2` 后缀；受控重启继续读取
  原 state 文件，不改变 run fingerprint，也不会重新上传已经记录成功的 key。

## 四节点配置

| 节点 | 地址 | CPU | post | download | process | upload |
|---|---|---:|---:|---:|---:|---:|
| node32 | 95.133.252.95 | 32C | 32 | 768 | 32 | 768 |
| node16 | 86.38.238.33 | 16C | 24 | 512 | 16 | 512 |
| node8a | 31.22.104.66 | 8C | 20 | 512 | 8 | 512 |
| node8b | 31.22.104.140 | 8C | 20 | 512 | 8 | 512 |

所有节点使用 `tmux` 会话 `cut`。32C 节点运行
`four_node_coordinator.sh`，其余节点只运行当前被协调器授权的分片。

## 调优证据

32C 从 `24/512/30/512` 上调到 `32/768/32/768`：

- 调整前两个稳态窗口：170.93、167.69 张/秒
- 调整后两个稳态窗口：170.71、166.67 张/秒
- 调整后发送约 20.7–21.6 MiB/s，CPU 约使用 2.7 核

16C 从 `16/384/14/384` 上调到 `24/512/16/512`：

- 调整前稳态窗口：78.98 张/秒
- 调整后两个稳态窗口：79.78、83.33 张/秒
- 调整后发送约 9.8–10.0 MiB/s，CPU 约使用 1.5–1.7 核

同一时间两台 8C 分别为 97.27、99.40 张/秒，发送约 12.6、13.0
MiB/s。四台最近 5,000 张的平均输出都在 129–133 KB，图片大小差异不足以
解释节点间速率差异。

结论：32C 和 16C 增加 CPU 与 HTTP/R2 worker 后没有可重复的吞吐提升，
当前瓶颈是各节点到源站/R2 的实际 I/O 路径，不是 WebP method=0 编码或 CPU。
继续增加 worker 只会增加排队和内存占用。当前高档参数运行稳定，保留它们以
容纳网络短时突发。

## 2026-07-20T01:51Z 生产快照

| 节点 | split1 state | success | 最近失败类型 | 实测张/秒 |
|---|---:|---:|---|---:|
| node32 | 120,727 | 120,727 | image_routes | 166.67 |
| node16 | 37,861 | 37,861 | image_routes | 83.33 |
| node8a | 97,348 | 97,354 | image_routes | 97.27 |
| node8b | 96,248 | 96,254 | image_routes | 99.40 |

运行中的 success/state 最多可暂差少量记录，因为两个 JSONL 分别缓冲刷新；
正常退出时会关闭并刷新。最近失败记录全部是预期的缺实际 HTTP 200 URL 的
整 post 隔离，没有 `upload` 阶段失败。

split1 按实测速率仍保持平衡，预计最慢节点剩余约 5.6 小时。随后 split2
预计约 3.5 小时，split3 预计约 3.3 小时；含每阶段固定预检和速率波动，
四节点全程预计约 12.5 小时。

## 运维记录位置

- 协调器状态：
  `/opt/pornpics-cut-700w/state/four_node_coordinator.json`
- 协调器日志：
  `/opt/pornpics-cut-700w/logs/four_node_coordinator.log`
- 分片元数据：
  `/opt/pornpics-cut-700w/state/{batch}_{node}_v2_run_metadata.json`
- 上传状态：
  `/opt/pornpics-cut-700w/state/{batch}_{node}_v2_uploaded_state.jsonl`
- 成功/失败/裁切日志：
  `/opt/pornpics-cut-700w/logs/{batch}_{node}_v2_{success,failed,crop}.jsonl`
- 受控调优前 attempt：
  `..._run_metadata_before_tune_*.json` 与 `..._exit_before_tune_*.code`

