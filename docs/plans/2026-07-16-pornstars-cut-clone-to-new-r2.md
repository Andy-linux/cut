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
- 清单输出总字节数为 `720,369,353,848`，远端不允许全量暂存图片。

示例映射：

```text
source_url = https://pornstar-data.mikolab.bid/cut/17798226/13.webp
bucket     = pornpics-cropped-v1
key        = cut/17798226/13.webp
r2_uri     = s3://pornpics-cropped-v1/cut/17798226/13.webp
```

## 目标 URL 与状态记录合约

配置文件只从受控路径读取，不提交或打印凭据。当前文件包含完整的 `R2_ACCOUNT_ID`、`R2_ACCESS_KEY_ID`、`R2_SECRET_ACCESS_KEY`、`R2_ENDPOINT` 和 `R2_BUCKET` 字段。

运行级状态必须记录：

- `run_id`
- 清单绝对路径、SHA-256、行数
- `source_base_url`
- `destination_endpoint`
- `destination_bucket`
- `destination_api_base_url`：在 canary 中从 boto3/botocore 实际采用的寻址方式解析并验证，不能假设一定是 path-style
- `destination_r2_base_uri = s3://{R2_BUCKET}/`
- `destination_public_base_url`：只有另外提供并验证公开域名时才填写，否则为 `null`
- 开始/结束时间、并发变化、累计统计和最终状态

每个对象至少记录：

- `post_id`、`image_index`、`image_name`
- `source_key`、`source_url`
- `destination_bucket`、`destination_key`
- `destination_api_url`：记录去掉签名查询参数后的实际 canonical API URL，禁止保存 presigned token
- `destination_r2_uri = s3://{bucket}/{key}`
- `destination_public_url`：未配置公开域名时为 `null`
- `expected_bytes`、`downloaded_bytes`、`uploaded_bytes`
- `sha256`、`content_md5`、R2 `etag`/`version_id`（若返回）
- `status`：`pending/downloading/uploading/uploaded/verified/skipped_existing/failed`
- GET/PUT/HEAD 尝试次数、HTTP/S3 状态、错误摘要和各阶段时间

状态使用本地 SQLite WAL，`destination_bucket + destination_key` 为稳定身份；周期性导出 Parquet/JSONL 摘要。图片本体不写入 SQLite 或磁盘。

## 内存流式传输

每个 worker 只处理一个对象：

1. 根据 `new_r2_key` 构造源 URL。
2. HTTP GET 分块读入受限内存缓冲区；不创建图片临时文件。
3. 校验 HTTP 状态、`image/webp`、RIFF/WEBP 文件头和清单字节数。
4. 在内存中计算 SHA-256 与 Content-MD5。
5. 使用 R2 `put_object` 把同一字节串写入相同 key，不做任何图像变换。
6. 把哈希、源 key 和 run ID 写入对象 metadata。
7. 对目标执行 `head_object`，核对 key、Content-Length 和 metadata 后标记 `verified`。
8. 释放内存，处理下一对象。

设置全局内存字节预算和单对象硬上限，避免少量异常大对象在高并发时放大内存。远端约 125 GiB 内存，但初始预算保守设为 4–8 GiB。

## 自适应并发

远端为 32 核、约 125 GiB 内存、预期千兆上下行。任务主要受小对象 HTTP GET、R2 PUT/HEAD 延迟和源站限流影响，不按 CPU 核数直接设置并发。

- canary 从并发 `8` 开始。
- 建议阶梯：`8 -> 16 -> 24 -> 32 -> 48 -> 64 -> 96 -> 128`。
- 每 60 秒或每 5,000 个完成对象评估一次。
- 当连接重置、429、5xx 和重试率低于 0.5%，p95 延迟稳定，且带宽仍有余量时升一级。
- 当错误率超过 2%、p95 延迟显著恶化或源站连续重置连接时，并发减半并进入冷却期。
- 初始自动上限为 `128`；没有实测证据不继续提高。
- GET 与 PUT/HEAD 分别统计，重试采用指数退避和 jitter。

## 幂等、冲突与恢复

- 同一 `run_id + destination + key` 已为 `verified` 时直接续跑跳过。
- 状态不存在但目标 key 已存在时执行 HEAD：metadata 哈希和长度一致才记为 `skipped_existing`。
- 目标同 key 存在但长度或哈希不一致时失败关闭并进入冲突清单，不静默覆盖。
- PUT 成功但状态写入前进程崩溃时，恢复流程通过 HEAD + metadata 重新确认，不重复修改 key。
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

当前阶段只确认方案并记录计划，不写新桶。开始真实 canary 前必须再次打印脱敏后的目标 bucket、endpoint 摘要、源/目标 key 示例、清单 SHA-256 和计划对象数，确认没有把 `r2_key` 与 `new_r2_key` 混用。
