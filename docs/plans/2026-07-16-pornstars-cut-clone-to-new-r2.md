# PornStars cut_700w 内存流式克隆到新 R2 执行方案

## 目标

把已核验的 `6,436,400` 个唯一 cut 输出对象，从公开源 URL 原字节克隆到新 Cloudflare R2 桶 `pornpics-cropped-v1`。目标 key 与清单中的 `new_r2_key` 完全一致，全部保持 `cut/` 前缀。

本方案不重新检测、不重新裁切、不重新编码、不删除旧数据，也不把图片批量落盘到本地或远端磁盘。图片字节只经过远端机器内存；凭据、状态库和日志允许持久化到磁盘。

## 固定数据合约

- 权威清单：`completed_cut_manifest.parquet`。
- 唯一对象数：`6,436,400`。
- 源基础地址：`https://pornstar-data.mikolab.bid/`。
- 源对象 URL：`https://pornstar-data.mikolab.bid/{new_r2_key}`。
- 目标 bucket：`pornpics-cropped-v1`。
- 目标 key：原样使用 `{new_r2_key}`。
- key 必须匹配 `^cut/[^/]+/[0-9]+\.webp$`。
- 禁止去掉 `cut/`，也禁止生成 `cut/cut/...`。
- `cropped=true` 为 `6,158,130` 条，`cropped=false` 为 `278,270` 条；本次按完整 `6,436,400` 条迁移。
- 清单输出总字节数为 `720,369,353,848`，作为历史审计基线；当前源对象可能有少量稳定变更，远端不允许全量暂存图片。

示例映射：

```text
source_url = https://pornstar-data.mikolab.bid/cut/17798226/13.webp
bucket     = pornpics-cropped-v1
key        = cut/17798226/13.webp
r2_base_url = <canary 从实际 R2 API 寻址解析出的无签名 HTTP base URL>
r2_url      = {r2_base_url}cut/17798226/13.webp
```

## 目标 URL 与状态记录合约

配置文件只从受控路径读取，不提交或打印凭据。当前文件包含完整的 `R2_ACCOUNT_ID`、`R2_ACCESS_KEY_ID`、`R2_SECRET_ACCESS_KEY`、`R2_ENDPOINT` 和 `R2_BUCKET` 字段。

运行级状态必须记录：

- `run_id`
- 清单绝对路径、SHA-256、行数
- `source_base_url`
- `destination_endpoint`
- `destination_bucket`
- `r2_base_url`：在 canary 中从 boto3/botocore 实际采用的寻址方式解析并验证，不能假设一定是 path-style
- 开始/结束时间、最后心跳、并发变化、累计统计和最终状态

每个对象至少记录：

- `post_id`、`image_index`、`image_name`
- `source_key`、`source_url`
- `destination_bucket`、`destination_key`
- `r2_url`：记录去掉签名查询参数后的实际 canonical R2 HTTP URL，禁止保存 presigned token
- `r2_sha256`：源图片原字节 SHA-256，同时写入目标对象 metadata，供后续去重与完整性核验
- `expected_bytes`、`downloaded_bytes`、`uploaded_bytes`、`source_size_mismatch`
- `content_md5`、R2 `etag`/`version_id`（若返回）
- `status`：`verified/skipped_existing/failed`
- GET/PUT/HEAD 尝试次数、错误摘要和各阶段时间

状态使用本地 SQLite WAL，以规范化 `endpoint + account + bucket` 的 SHA-256 `destination_id` 加 `destination_key` 为稳定身份；运行结束写出 JSON 摘要。图片本体不写入 SQLite 或磁盘。

## 内存流式传输

每个 worker 只处理一个对象：

1. 根据 `new_r2_key` 构造源 URL。
2. HTTP GET 分块读入受限内存缓冲区；不创建图片临时文件。
3. 校验 HTTP 状态、`image/webp`、RIFF/WEBP 文件头，并要求响应声明的 Content-Length 与实际 body 长度一致。
4. 在内存中计算 SHA-256 与 Content-MD5。
5. 将清单 `expected_bytes` 与实际 `downloaded_bytes` 比较并记录 `source_size_mismatch`；历史长度不同只触发审计标记，不覆盖当前源 URL 的传输权威性。
6. 使用 `If-None-Match: *` 条件 PUT，把同一字节串写入相同 key，不做任何图像变换，并把哈希、源 key、run ID、清单长度和 mismatch 标记写入对象 metadata。
7. 条件 PUT 返回 412 时说明 key 已存在；执行 HEAD，同长度且 SHA-256 metadata 一致才标记 `skipped_existing`，否则失败关闭。409 条件请求冲突只重试条件 PUT，不降级成覆盖写。
8. 新写入成功后执行 `head_object`，核对 Content-Length 和 SHA-256 metadata 后标记 `verified`。
9. 释放内存，处理下一对象。正常新对象只需要一次目标 HEAD，避免全量执行额外的写前 HEAD。

设置全局内存字节预算和单对象硬上限，避免少量异常大对象在高并发时放大内存。远端约 125 GiB 内存，但初始预算保守设为 4–8 GiB。

## 自适应并发

远端为 32 核、约 125 GiB 内存、预期千兆上下行。任务主要受小对象 HTTP GET、R2 PUT/HEAD 延迟和源站限流影响，不按 CPU 核数直接设置并发。

- 首次 10 条 canary 使用并发 `2`，扩大到 1,000 条时使用并发 `8`。
- 初始阶梯：`8 -> 16 -> 24 -> 32 -> 48 -> 64 -> 96 -> 128`；取得实测余量证据后可继续 `160 -> 192 -> 224 -> 256 -> 320 -> 384 -> 448 -> 512`。
- 每 60 秒或每 5,000 个完成对象评估一次。
- 当连接重置、429、5xx 和重试率低于 0.5%，p95 延迟稳定，且带宽仍有余量时升一级。
- 当错误率超过 2%、p95 延迟显著恶化或源站连续重置连接时，并发减半并进入冷却期。
- 初始自动上限为 `128`。生产在 128 并发持续零失败后，10 秒实测仅约 `5.08 MiB/s` 下行与 `5.10 MiB/s` 上行，CPU/内存仍有明显余量，因此先逐档试探至 `256`。256 连续稳定后，实测双向总吞吐仍仅约 `21.78 MiB/s`，FD 约 492；将 wrapper 的软 `nofile` 从 1024 提高到 4096 后，允许最终逐档试探到 `512`。任何错误率或 p95 恶化仍立即回退。
- GET 与 PUT/HEAD 分别统计，重试采用指数退避和 jitter；p95 延迟超过健康基线 1.5 倍时即使错误率低也降并发。

## 幂等、冲突与恢复

- 同一 `run_id + destination + key` 已为 `verified` 时直接续跑跳过。
- 状态不存在但目标 key 已存在时，条件 PUT 原子拒绝覆盖，再执行 HEAD；metadata 哈希和长度一致才记为 `skipped_existing`。
- 目标同 key 存在但长度或哈希不一致时失败关闭并进入冲突清单，不静默覆盖。
- PUT 成功但状态写入前进程崩溃时，恢复流程由条件 PUT 的 412 分支通过 HEAD + metadata 重新确认，不重复修改 key。
- 源对象 404、非 WebP、长度不符或持续连接失败时只记失败，不向目标上传坏对象。
- 不调用源端或旧桶的 DELETE；目标桶也不做批量清理。

## 实施步骤

1. 在仓库新增独立克隆 runner、SQLite 状态层和纯函数 key/URL 构造器。
2. 添加单元测试：key 原样映射、禁止双 `cut/`、内存上限、GET/PUT/HEAD 重试、状态恢复、目标冲突和 URL 字段。
3. 本地只运行 mock 测试与 `--dry-run`，不使用真实凭据。
4. 把 runner、Parquet 清单和受控凭据部署到 `pornpics-upload-fin-03`；凭据权限设为 `0600`。
5. 只读验证清单哈希与行数，并认证目标 bucket 身份。
6. 用最终 key 执行 100–1,000 条 canary，并完整 GET -> PUT -> HEAD 验证。
7. canary 通过后从并发 8 开始全量，按上述规则自适应抬升。
8. 最终输出计划数、verified、skipped、failed、冲突、目标 key 对账和失败重试清单。

## 启动闸门

用户已授权正式执行；真实 canary 启动前仍必须打印脱敏后的目标 bucket、endpoint 摘要、源/目标 key 示例、清单 SHA-256 和计划对象数，确认没有把 `r2_key` 与 `new_r2_key` 混用。

生产入口还必须显式提供并精确匹配：run ID、清单 SHA-256、`6,436,400` 行、源 base URL、目标 bucket 和 `--confirm-write`。任何一项不匹配都在创建 R2 客户端前失败。

## 2026-07-16 实施里程碑

- 已完成独立内存流式 R2 克隆 runner、SQLite WAL 断点状态、目标身份锁定、URL/SHA-256 记录和自适应并发控制。
- 已把零覆盖策略收紧为原子条件 PUT，并覆盖 412 已存在核验、409 重试和冲突失败测试。
- 已加入运行心跳与周期性计数；可捕获的应用异常会从持久化快照写入失败状态和 JSON 摘要。SIGTERM/SIGKILL 等进程级中断可能保留 `running`，由最后心跳识别并在续跑时恢复。
- 本地 mock/回归测试、Ruff、Python 编译和 mypy（忽略第三方无类型声明）均作为部署闸门；真实目标只在远端 canary 阶段写入。
- 真实 canary 已完成 1,000 条、失败 0，认证回读样本的 SHA-256、长度和 WebP 文件头全部一致。
- 全量初跑发现历史清单长度与当前源对象存在少量稳定分歧；串行重复取样确认源 WebP、ETag、SHA-256 和 body 长度稳定。传输合约已修正为“响应自洽 + SHA/HEAD 验证”，并新增 `source_size_mismatch` 审计字段。
- 内存预算在取得源 Content-Length 后一次性申请实际长度的两倍，并持续持有到 PUT/HEAD 完成；单对象超预算立即失败，多 worker 长度上浮测试确认无部分配额互锁。

## 生产运行记录

- 执行主机：`pornpics-upload-fin-03`（`95.133.252.95`），运行根目录 `/opt/pornpics-r2-clone`。
- 目标 `r2_base_url`：`https://5f3daefd60c515dd15faad05ec4d729d.r2.cloudflarestorage.com/pornpics-cropped-v1/`。
- 首次 10 条并发 2 和累计 1,000 条并发 8 的 canary 均为零失败；目标认证回读的 SHA-256、长度和 WebP 文件头一致。
- 发现并修复历史清单长度分歧后，对前 12,000 条做固定并发 4 的有界续跑：`11,559` 条状态跳过、`441` 条提交并全部成功，最终该范围失败为 0。
- 有界续跑中恢复了 `287` 条“目标已写入但 SQLite 未提交”的对象，均经条件 PUT 412 与 HEAD/SHA 核验记为 `skipped_existing`，未覆盖目标。
- 全量任务已在 `tmux:r2clone_full` 恢复，状态库 `/opt/pornpics-r2-clone/state/clone.sqlite`，日志 `/opt/pornpics-r2-clone/logs/full.log`，完成摘要将写入 `/opt/pornpics-r2-clone/state/full_summary.json`。
- 2026-07-16 16:14 UTC 快照：目标状态对象 `30,560`，其中 `verified=30,045`、`skipped_existing=515`、失败 0；并发已从 8 逐级升至 128，最近窗口约 4,198 条/分钟、p95 约 2.36 秒。
- 进程 RSS 约 504 MiB，整机可用内存约 123 GiB，状态目录约 31 MiB，磁盘剩余约 158 GiB；图片仍未落盘。
- 该快照表示任务健康运行中，不表示 6,436,400 条已经全部完成；最终以 run 状态、对象计数和目标回读对账为准。
- 已新增完成后自动终审器 `r2_clone_finalize.py` 与单实例 watcher：只有 `full.exit=0` 且 SQLite run 为 `complete`、成功对象恰好 `6,436,400` 时才继续。
- 终审会流式导出 `/opt/pornpics-r2-clone/exports/final_clone_manifest.parquet`，记录 post/image/key、`r2_base_url`、`r2_url`、`r2_sha256`、字节数、mismatch 与状态，并记录文件 SHA-256。
- 终审随后遍历 R2 全部 `cut/` 对象，与 SQLite 的每个 `destination_key + downloaded_bytes` 按二进制顺序逐条对账，再认证回读 20 个 reservoir 样本；对象数、总字节、逐 key/size 或样本 SHA/WebP/metadata 任一不符都不会生成完成标记。
- 终审凭据必须用 endpoint/account/bucket 重算出与 run 相同的 `destination_id`；watcher 使用 `flock` 防止双实例竞争，分页具有重试和 continuation-token 回环检测。
- 最终证据写入 `/opt/pornpics-r2-clone/state/final_audit.json`，仅审计成功时创建 `/opt/pornpics-r2-clone/state/final_audit.done`。
- 生产扩容实测：128 并发时约 `10.18 MiB/s` 双向总吞吐、持续零失败；将控制阶梯扩到 160/192/224/256 后，256 并发连续三个 5,000 条窗口仍为失败 0，p95 约 `3.03–3.12` 秒。
- 256 并发时实测约 `10.85 MiB/s` 下行、`10.93 MiB/s` 上行，FD 约 492、连接约 485、RSS 约 880 MiB。系统 hard nofile 为 1,048,576；最终 wrapper 使用 `ulimit -n 4096`，512 并发是本次任务的最终上限，不再继续提高。
- 2026-07-16 16:56 UTC 快照：目标状态对象 `190,102`，其中 `verified=189,068`、`skipped_existing=1,034`、失败 0；终审 watcher 继续等待全量完成。
- 2026-07-16 17:10 UTC 首次部署 512 上限版本，wrapper 的软 `nofile` 已核实为 4,096。旧 runner 收到 Ctrl-C 后超过 120 秒仍停在工作线程收尾，随后用 SIGTERM 结束；目标条件写与状态恢复生效，`skipped_existing` 增加 1,117 条，未覆盖同 key 对象且失败仍为 0。
- 自适应阶梯 `256 -> 320 -> 384 -> 448 -> 512` 的升级窗口均失败 0；冷启动首窗 p95 为 6.843 秒，随后 320/384/448 的 p95 分别恢复到 2.564/2.736/2.757 秒。
- 512 并发连续三个 5,000 条稳态窗口失败 0，p95 为 2.872/2.868/2.850 秒。10 秒网络实测约 `23.62 MiB/s` 下行、`23.64 MiB/s` 上行，总计 `47.25 MiB/s`；FD 约 976、连接约 969、RSS 约 1.22 GiB，均明显低于已配置上限。
- 2026-07-16 17:14 UTC 快照：目标状态对象 `296,142`，其中 `verified=293,991`、`skipped_existing=2,151`、失败 0；`tmux:r2clone_full` 与 `tmux:r2clone_finalize` 均在线，512 作为正式最终并发上限继续运行。
- 17:16 UTC 过程审计发现首次 512 wrapper 把规范 `pornstars-cut-...` 错拼为 `pornostars-cut-...`。目标 bucket、destination ID、key、条件写与 SHA 合约均未改变，因此对象字节和 key 未传错；影响仅限 SQLite 的对象/并发事件归属与 run 心跳。
- 停止该进程后先生成一致性备份 `/opt/pornpics-r2-clone/state/clone.before-run-id-fix.20260716T171915Z.sqlite`，大小 `312,823,808` 字节，SHA-256 为 `4f9dbda2b14dd68959593015f68a0d94183462fcb92e8df3a7c2f45a0f3e95de`。随后单事务把 `71,716` 个成功对象和 `14` 条并发事件迁回规范 run；错误 run 保留为 `superseded_run_id_typo` 审计记录，迁移后错误 run 下对象为 0。
- 17:19 UTC 已用正确 `pornstars-cut-...` 参数恢复全量任务；规范 run 心跳恢复更新，对象记录全部归一。生产闸门新增独立 `--expected-run-id`，后续任何 run ID 拼写分歧都会在创建 R2 客户端前失败。
- 新闸门在远端用错误 `pornostars-cut-...` 做只读负向验证：进程以 exit 1 返回 `run ID does not match independent confirmation`，且未创建探针状态库或 R2 客户端。完整测试为 105 passed，Ruff、mypy、编译和 diff 检查均通过。
- 2026-07-16 17:24 UTC 修复后快照：成功对象 `383,718`，其中 `verified=379,495`、`skipped_existing=4,223`、失败 0；错误 run 下对象为 0，规范 run 心跳更新正常。512 并发恢复后连续六个稳态窗口 p95 约 2.90–3.05 秒，两个 tmux 会话继续在线。
- 2026-07-16 17:28 UTC 做不停机中期审计：流式检查当时已有的 `430,065` 条状态记录，key/source_key、规范 run、`r2_base_url`、`r2_url`、64 位 `r2_sha256` 及状态对应的字节语义均为 0 违规。`verified` 要求上传字节等于下载字节；`skipped_existing` 的 `uploaded_bytes=0` 表示本次条件 PUT 未覆盖目标，目标长度与 SHA 已由 HEAD 验证。
- 中期审计同时对最近 5 个目标对象做认证 R2 GET，全部通过目标长度、原字节 SHA-256、WebP 文件头和对象 metadata SHA 校验。审计结束时成功对象 `436,325`，其中 `verified=432,102`、`skipped_existing=4,223`、失败 0；最近四个 512 窗口 p95 为 2.95/2.91/2.88/2.79 秒。
- 2026-07-16 17:33 UTC 越过 50 万里程碑：成功对象 `504,976`，其中 `verified=500,753`、`skipped_existing=4,223`、失败 0；缺失/异常 `r2_sha256` 为 0，非规范 run 对象为 0。512 并发最近窗口 p95 约 2.58–2.85 秒，FD 约 989、连接约 982、RSS 约 1.34 GiB，上传与终审 watcher 均继续在线。
- 2026-07-16 18:10 UTC 完成 100 万里程碑不停机审计：流式检查快照内 `1,019,511` 条状态记录，key/source_key、规范 run、`r2_base_url`、`r2_url`、`r2_sha256` 和状态字节语义均为 0 违规；其中 `verified=1,015,288`、`skipped_existing=4,223`、失败 0，记录的目标原字节合计 `110,346,351,552`。
- 该快照有 `12,356` 条 `source_size_mismatch`，均为当前源对象与历史清单长度不同的审计标记，传输仍以当前响应自洽、SHA 和目标 HEAD 为准。使用固定种子 reservoir 选取 10 个跨 key 分布样本做认证 R2 GET，长度、SHA-256、WebP 文件头和 metadata SHA 全部通过。
- 100 万审计时 runner 仍为 512 并发，FD 约 989、连接约 982、RSS 约 1.61 GiB，整机可用内存约 122 GiB、磁盘剩余约 157 GiB；上传与终审 watcher 均在线。

### 2026-07-17 全量完成与终审记录

- 00:19 UTC 首次全量清单扫描结束：成功状态 `6,436,347`，失败 `53`；失败均为源站瞬时错误（`HTTP 520` 50 条、读取超时 3 条），没有 R2 冲突或覆盖写。对失败样本的内存探测随后均恢复为 HTTP 200、WebP 文件头和记录长度一致。
- 01:01 UTC 在确认旧上传和旧 watcher 均已退出后，用同一规范 run ID、同一 manifest 和同一目标桶重跑 wrapper；SQLite 成功记录全部续跑跳过，仅重试失败状态，53 条全部恢复成功。最终 run 状态为 `complete`，`verified=6,432,177`、`skipped_existing=4,223`、`failed=0`，成功总数 `6,436,400`。
- 02:41 UTC 完成独立终审并创建 `final_audit.done`：状态对象数 `6,436,400`、失败 `0`、缺失审计字段 `0`、映射不一致 `0`；`source_size_mismatch=92,068` 仅为历史清单长度差异标记。目标原字节合计 `720,570,218,364`。
- R2 `cut/` 全量分页对账 `6,437` 页，key 数 `6,436,400`、总字节 `720,570,218,364`、非法 key `0`，逐 key+size 清单匹配为 `true`。Parquet 导出 `6,436,400` 行、`749,834,553` 字节，SHA-256 `cce16fd48d22af484e4fa84f9fa39dd7f171465e5de8770cf52a9895749f15c8`。
- 固定种子抽取的 20 个目标对象全部认证回读通过：原字节 SHA-256、长度、WebP 文件头和对象 metadata SHA 均匹配；最终 `final_audit.exit=0`，最终化守护进程正常结束。
