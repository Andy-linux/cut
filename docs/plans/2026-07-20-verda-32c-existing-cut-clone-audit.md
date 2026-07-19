# Verda 32C 已有 cut_700w 回传记录审计

## 审计范围

- 主机：`95.133.252.95`。
- 旧回传目录：`/opt/pornpics-r2-clone`。
- 当前裁切目录：`/opt/pornpics-cut-700w`。
- 本次只读取远端本地记录和本地 Parquet，不调用生产上传、不修改 R2，也不重新验证源 URL。

## 已有回传结论

32C 本地记录确认：此前已把 `6,436,400` 个 cut 输出对象原字节回传到新桶 `pornpics-cropped-v1`，目标 key 均位于 `cut/` 前缀。

最终 SQLite 与审计文件记录：

- canonical run ID：`pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1`。
- run 状态：`complete`。
- `verified=6,432,177`。
- `skipped_existing=4,223`。
- `failed=0`。
- 唯一对象和唯一 key：均为 `6,436,400`。
- 目标总字节：`720,570,218,364`。
- 非 `cut/` key：0。
- error 行：0。

完成证据：

- `/opt/pornpics-r2-clone/state/clone.sqlite`
- `/opt/pornpics-r2-clone/state/full_summary.json`
- `/opt/pornpics-r2-clone/state/final_audit.json`
- `/opt/pornpics-r2-clone/state/final_audit.done`
- `/opt/pornpics-r2-clone/exports/final_clone_manifest.parquet`

最终清单：

- 行数：`6,436,400`。
- 大小：`749,834,553` 字节。
- SHA-256：`cce16fd48d22af484e4fa84f9fa39dd7f171465e5de8770cf52a9895749f15c8`。

终审曾对目标桶 `cut/` 做全量分页：

- 页数：`6,437`。
- 对象：`6,436,400`。
- 总字节：`720,570,218,364`。
- 非法 key：0。
- 逐 key + size 清单匹配：true。
- 20 个认证回读样本的长度、SHA-256、WebP 文件头及 metadata SHA 均通过。

旧回传配置与当前裁切部署的目标 bucket、endpoint 相同。

## 与当前三批输入的 key 重叠

使用旧 `completed_cut_manifest.parquet`、当前共享逐图路由及三个 `post_ids.txt`，按 `(post_id, image_index)` 计算当前可处理输出与旧 `new_r2_key` 的精确重叠：

| 批次 | 当前可处理图片 | 旧清单 post | 旧清单对象 | 当前完整 post 上同 key 重叠 | 当前新增 key |
|---|---:|---:|---:|---:|---:|
| split 1 | 12,701,997 | 168,597 | 3,087,471 | 3,084,156 | 9,617,841 |
| split 2 | 5,509,014 | 0 | 0 | 0 | 5,509,014 |
| split 3 | 8,824,554 | 186,000 | 3,239,735 | 3,239,096 | 5,585,458 |
| 合计 | 27,035,565 | 354,597 | 6,327,206 | **6,323,252** | **20,712,313** |

另有 `3,954` 个旧对象属于当前缺 URL、整 post 隔离的 post，本轮不会上传。旧清单中有 `109,194` 个对象对应的 post 不在当前三批输入中。

## 审计时发现的旧版本风险

审计时已部署的旧版 `post_crop_pipeline.py` 上传路径直接调用普通 `put_object`：

- 没有 `If-None-Match: *`。
- 没有上传前 `HEAD`。
- 没有基于旧 clone manifest 的跳过。
- 当前 state 文件为空，只能跳过本轮自己已记录成功的对象。

因此，旧版若直接启动三批生产，`6,323,252` 个同 key 对象会被覆盖，不会自动保留或跳过。是否允许覆盖取决于旧 700w 输出是否应被当前检测和当前裁切策略重新生成；现有本地记录只能证明旧对象完整迁入，不能证明新旧输出字节必然相同。

在明确“跳过旧对象、允许重算覆盖、或使用新版本前缀”之前，不应启动旧版生产任务。

## 2026-07-20 保留旧结果部署

用户选择保留旧结果，只裁切剩余部分。代码提交
`5c5ae226d0a2f4786e37106de917adc47e78378b` 已部署到 16C 和 32C：

- 两台均配置同一只读 `completed_cut_manifest.parquet`。
- 文件 SHA-256：
  `75d4c73b02d69c0713960a0da560df6e08674eb444026868d55a2ed418ce956f`。
- 独立确认行数：`6,436,400`。
- 清单每行必须严格匹配 `cut/{post_id}/{image_index}.webp`，否则在创建客户端前整批退出。
- 命中清单的 key 不下载为输出、不编码、不上传；`--force` 也不能绕过。
- 只有命中的 0/1 图仍是剩余兄弟图的策略样本时，才读取源图参与推断，但仍不写回旧 key。
- 当前三批预计保留 `6,323,252` 个同 key 旧对象，只生成剩余
  `20,712,313` 个新 key。
- 两台完整加载均得到 `6,436,400` 个保护 token；16C/32C 峰值 RSS
  约为 952/955 MiB。
- 两台均为 `130 passed`，生产进程尚未启动，`tmux cut` 保持空闲。
