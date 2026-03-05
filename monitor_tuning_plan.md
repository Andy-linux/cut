# 监控与调优链路方案（post_crop_pipeline）

> 目标：通过可观测性 + 分阶段调参，持续提升全链路吞吐与稳定性；当单侧资源触顶且收益趋于 0 时，确认瓶颈并收敛配置。

## 1. 适用范围

- 主流程：`post_crop_pipeline.py`
- 策略模块：`wm_crop_policy.py`
- 监控脚本：`monitor_post_crop.py`
- 说明：`wds_r2_pipeline.py` 仅作参考脚本，不作为当前主链路入口。

## 2. 前置条件

1. 依赖已安装（见 `requirements.txt`）。
2. `.env` 中关键配置可用：
   - `POST_CROP_CSV_PATH`
   - `POST_CROP_METADATA_PARQUET`
   - `POST_CROP_DOWNLOAD_URL_TEMPLATE`（或 `POST_CROP_BASE_URL_TEMPLATE`）
   - 非 dry-run 时还需 R2 相关变量。
3. 确认输入文件可访问，先用小样本压测（如 `--max-posts 50~200`）。

## 3. 监控采集方案

使用 `monitor_post_crop.py` 采集两类信号：

1. 进程/主机负载
   - 进程：CPU%、RSS、VMS、线程数、FD 数、进程 IO 吞吐。
   - 主机：loadavg、磁盘读写吞吐、网络收发吞吐。

2. 全链路业务指标（日志反推）
   - `post_crop_success.jsonl`：成功总量与速率。
   - `post_crop_failed.jsonl`：失败总量、按 `stage` 分布。
   - `post_crop_croplog.jsonl`：裁切应用与 skip 推断。
   - `post_crop_uploaded_state.jsonl`：状态累计写入量。

监控输出为 JSONL，便于后续离线分析与可视化。

## 4. 基线压测（必须先做）

先跑一轮基线（30~60 分钟），不要一上来就极限并发。

```bash
python monitor_post_crop.py \
  --command "python post_crop_pipeline.py --max-posts 100 --dry-run" \
  --shell \
  --interval 2 \
  --summary-every 5 \
  --jsonl-output output/post_crop_metrics_baseline.jsonl
```

真实上传场景（确认凭据后）：

```bash
python monitor_post_crop.py \
  --command "python post_crop_pipeline.py --max-posts 100" \
  --shell \
  --interval 2 \
  --summary-every 5 \
  --jsonl-output output/post_crop_metrics_upload.jsonl
```

## 5. 瓶颈识别规则

### 5.1 CPU 瓶颈（裁切侧）
- 现象：`proc_cpu_percent` 持续高位，吞吐不再提升。
- 行动：优先调整 `process_workers`，再看 `process_max_inflight`。

### 5.2 网络或远端限流（下载/上传侧）
- 现象：网络吞吐接近平台上限，失败 stage 主要在 `download` 或 `upload`，重试增多。
- 行动：
  - 降 `download_workers` / `upload_workers`
  - 同步调 `http_pool_connections` / `r2_max_pool_connections`
  - 适度拉长 timeout 与 retry backoff。

### 5.3 内存与 IPC 压力
- 现象：RSS 持续攀升、抖动明显、吞吐下降。
- 行动：降低三段 `*_max_inflight`，控制在途任务和图片字节缓存峰值。

### 5.4 日志/磁盘写入瓶颈
- 现象：磁盘写吞吐高、CPU 不满但吞吐受限。
- 行动：降低并发峰值，必要时将日志目录放在更快磁盘。

## 6. 调参顺序（负载均衡闭环）

每轮只改 1~2 个参数，保留可比性。

1. 固定 `process_workers`（建议接近物理核数）。
2. 扫描下载/上传并发：
   - `download_workers`
   - `upload_workers`
3. 扫描在途深度：
   - `download_max_inflight`
   - `process_max_inflight`
   - `upload_max_inflight`
4. 调连接池匹配并发：
   - `http_pool_connections`
   - `r2_max_pool_connections`
5. 最后调稳定性参数：
   - `download_connect_timeout`
   - `download_read_timeout`
   - `download_retries` / `upload_retries`
   - `download_retry_base` / `upload_retry_base`

## 7. 收敛判定（何时认为到瓶颈）

满足以下条件可判定接近瓶颈：

1. 连续 2~3 轮调参后，吞吐提升 < 3%~5%。
2. 任一关键资源长期高占用（CPU/网络/磁盘）且错误率开始上升。
3. 继续加并发只带来重试、超时、失败增长，不带来有效吞吐增长。

此时应锁定“最佳稳态配置”作为生产默认值。

## 8. 建议的三档配置策略

1. 稳态档（默认）
   - 中等并发，优先稳定与可恢复性。
2. 均衡档（高峰）
   - 适度提高下载/上传并发，观察错误率与 RSS。
3. 冲刺档（压测）
   - 高并发短时运行，仅用于定位极限瓶颈，不建议长期生产。

## 9. 交付物与复盘

每轮调优至少保留：

1. JSONL 监控文件（`output/post_crop_metrics_*.jsonl`）。
2. 主程序 success/failed/crop/state 日志。
3. 参数快照（本轮 `.env` 或命令行参数）。
4. 结论摘要：吞吐、失败率、瓶颈归因、下一轮动作。

---

如果后续要做自动负载均衡，可在监控脚本基础上再增加“阈值触发器 + 动态重启参数模板”机制，实现半自动调参闭环。
