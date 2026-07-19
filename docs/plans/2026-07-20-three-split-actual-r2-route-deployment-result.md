# 三批逐图实际 R2 路由部署与数据质量记录

## 部署范围

- 代码分支：`codex/pornpics-r2-audit`。
- 功能基线：`37398c8eb3747d1e8578b4d3b08121463c929619`。
- 部署时附加兼容修补：Pandas 3 读取 Parquet 空字符串列时允许 `NaN` 空值哨兵；只修改测试断言，不改变生产路由或裁切逻辑。
- 16C `86.38.238.33`：split 1、split 2。
- 32C `95.133.252.95`：split 3。
- 两台共用同一逐图路由文件，不使用各 split 的旧 `current_deployment` 或 `source_routes.parquet`。
- 没有启动生产下载、裁切或 R2 上传。

## 远端文件布局

两台共享：

```text
/opt/pornpics-cut-700w/input/shared/
  pornpics_post_image_routes_20260715.parquet
  pornpics_post_image_routes_20260715.manifest.json
```

16C：

```text
/opt/pornpics-cut-700w/input/batches/split_1_first_batch_hits/
  watermark_detection.csv
  post_ids.txt
/opt/pornpics-cut-700w/input/batches/split_2_multilingual_pornstars/
  watermark_detection.csv
  post_ids.txt
/opt/pornpics-cut-700w/bin/run_split_1.sh
/opt/pornpics-cut-700w/bin/run_split_2.sh
```

32C：

```text
/opt/pornpics-cut-700w/input/batches/split_3_remaining/
  watermark_detection.csv
  post_ids.txt
/opt/pornpics-cut-700w/bin/run_split_3.sh
```

两台 `runtime.env` 均配置：

```dotenv
POST_CROP_IMAGE_ROUTES_PARQUET=/opt/pornpics-cut-700w/input/shared/pornpics_post_image_routes_20260715.parquet
```

每个批次脚本固定独立的 CSV、run ID、state、success、failed 和 crop JSONL；split 1、2 在 16C 上顺序运行，不并行混写。

## 文件完整性

共享路由：

- 字节数：99,086,477。
- SHA-256：`23ba836ad28504d261788a3c4b39aed712b3d42fe559e2eea549b0dade5a835e`。
- 两台远端的字节数和 SHA-256 均与本地一致。

分批输入 SHA-256：

| 批次 | watermark_detection.csv | post_ids.txt |
|---|---|---|
| split 1 | `e438fcdf4597c36afb6c421141b492c3519cc88b4658824762cd3d935b45996b` | `cd1656ca074065b0d7fe3884591a165fde5be5186073d3a25d3ffbccee01aaeb` |
| split 2 | `3dd58f85038759501a141eab3f000dc3b33fcd231f0fb735cfafd662e24ef3e6` | `424b71b6fea8ebed980dbdeee2c28cd42ac5f005cf7ee5aaa313236f7e1da66d` |
| split 3 | `f88963abba27c7e50de20348720dec480a86ac2a96a6ac5491090efd56edd80a` | `e5187b2ababb3fcf6206e753e417fd8c7487d69fd8901adb84935c14023288d7` |

所有远端哈希均与本地一致。

## 检测输入质量

| 批次 | 检测 post | 检测行 | custom_id 重复 | 非 0/1 样本 | bbox JSON 无效 | 水印/bbox 冲突 |
|---|---:|---:|---:|---:|---:|---:|
| split 1 | 702,847 | 1,405,694 | 0 | 0 | 0 | 0 |
| split 2 | 319,936 | 639,872 | 0 | 0 | 0 | 0 |
| split 3 | 509,917 | 1,019,834 | 0 | 0 | 0 | 0 |
| 合计 | 1,532,700 | 3,065,400 | 0 | 0 | 0 | 0 |

- 三批 post 交集为 0。
- 每批 `post_ids.txt` 与检测 CSV 的 distinct post 完全一致。
- 路由覆盖三批全部 1,532,700 个 post，缺失 parent post 为 0。

## 路由与可处理规模

逐图 grain 为唯一 `(post_id,image_index)`：

本次不重新对 2,700 万 URL 发起在线存在性验证。以下 URL 完整性统计直接使用已经完成验证的共享路由文件中的 `source_status`、`source_is_valid`、`source_http_status` 及其 manifest；部署侧只核对文件 SHA-256、schema、identity 唯一性和三批 post join 覆盖。

- 全局路由行：27,606,303。
- distinct image identity：27,606,303，重复为 0。
- 空 post/image identity：0。
- 有 URL 但状态不是确认 HTTP 200 的行：0。

三批：

| 批次 | 输入 post | 路由图片 | URL 完整 post | 可处理图片 | 缺 URL 隔离 post | 隔离 post 图片 | 实际缺 URL 图片 |
|---|---:|---:|---:|---:|---:|---:|---:|
| split 1 | 702,847 | 12,711,792 | 702,369 | 12,701,997 | 478 | 9,795 | 489 |
| split 2 | 319,936 | 5,510,292 | 319,871 | 5,509,014 | 65 | 1,278 | 65 |
| split 3 | 509,917 | 8,825,645 | 509,858 | 8,824,554 | 59 | 1,091 | 68 |
| 合计 | 1,532,700 | 27,047,729 | 1,532,098 | 27,035,565 | 602 | 12,164 | 622 |

质量结论：

- 可处理图片率：99.9550%。
- 缺 URL 隔离 post 率：0.0393%。
- 实际缺 URL 图片率：0.0023%。
- 因整 post fail-closed 而隔离的图片率：0.0450%。
- 没有大规模缺失。当前可处理规模约 2,704 万张，不是 2,000 万整；比粗估高约 704 万张。
- 602 个不完整 post 会整 post 零上传并计入失败，因此全量结束时管线预期返回退出码 2。该退出码表示存在预期隔离项，不代表其余完整 post 未处理。

## 新路由行为确认

- candidate 集合为检测 CSV post 与逐图路由覆盖的交集。
- 下载使用每图实际 `source_url`，不再用 `downloaded_count` 拼固定域名。
- 同一 post 可以跨来源 host。
- 上传 key 固定为 `cut/{post_id}/{原始 image_index}.webp`。
- 非连续原始 index 不重新编号。
- 任一 post 存在无确认 HTTP 200 URL 的图片时，该 post 本轮零上传。
- run fingerprint v2 绑定检测 CSV 和共享路由文件 identity，换输入快照必须换 run ID。

## 验证证据

- 本地：`121 passed`；本次路由、裁切、启动器及对应测试文件的定向 Ruff 检查通过；Python 语法编译通过。
- 全仓 Ruff 仍有 4 个与本次部署无关的既有告警，位于 `monitor_post_crop.py` 和 `wds_r2_pipeline.py`；本次未扩展范围修改这些旧脚本。
- 两台远端：各 `121 passed`、Python 语法编译通过。
- Python 3.12 测试期间各有一条“多线程进程 fork”弃用警告；测试成功，dry-run 不创建裁切子进程。
- R2 凭据目标确认和 `cut` prefix 保持原配置。
- 为确认两台新部署节点具备源站连通性，仅各批抽取 1 张执行只读 Range GET；这不是对全量 URL 的重复验证：
  - split 1 sample：HTTP 206，读到首字节。
  - split 2 sample：HTTP 206，读到首字节。
  - split 3 sample：HTTP 206，读到首字节。
- 真实 CSV + 完整共享路由 dry-run：
  - split 1 / 16C：退出码 0，约 7 分 24 秒，上传 0。
  - split 2 / 16C：退出码 0，约 7 分 23 秒，上传 0。
  - split 3 / 32C：退出码 0，约 3 分 29 秒，上传 0。
- 每次 dry-run 都完成全路由覆盖预检、生成独立 run fingerprint，并确认节点对应并发档与裁切上限 9%/15%/10%/10%。

完整路由在当前 Python/PyArrow 实现中会扫描两次。单-post 验收测得固定启动开销约为 16C 7.4 分钟、32C 3.5 分钟；正式批次也会承担该启动开销，随后才开始数千万图片下载/裁切。该开销是本地路由解析，不代表远端千兆网络吞吐。

## 生产启动

32C：

```bash
tmux attach -t cut
/opt/pornpics-cut-700w/bin/run_split_3.sh
```

16C 先运行：

```bash
tmux attach -t cut
/opt/pornpics-cut-700w/bin/run_split_1.sh
```

检查 split 1 的 success/failed/state 后，再手动运行：

```bash
/opt/pornpics-cut-700w/bin/run_split_2.sh
```

不要把 split 1、2 在 16C 同时运行。两批使用独立状态和日志，但并发运行会争用全部 CPU/连接池。

## 当前快照限制

当前三批仍是第三批 Gemini 补跑前的版本，也未恢复此前因索引不连续排除的 270 个 post。此次结论只适用于已部署的这三个当前快照。后续重新生成最终生产输入时，应替换对应 CSV/post_ids、重新核验哈希和覆盖率，并使用新的稳定 run ID，不能复用本轮 fingerprint/state。
