# Verda 32C cut_700w 部署记录

## 结果

- 目标机：`95.133.252.95`（32 vCPU、125 GiB RAM、根盘约 193 GiB，部署时可用约 150 GiB）。
- 隔离目录：`/opt/pornpics-cut-700w`。
- 应用提交：`15aef64d86146f7198aa66f8707c80f1df044e90`。
- GitHub 分支：`codex/pornpics-r2-audit`。
- 目标桶：`pornpics-cropped-v1`。
- 对象键：`cut/{post_id}/{image_index}.webp`。
- 当前状态：待命；正式检测 CSV 和 metadata Parquet 尚未放入输入目录，未启动生产管线，未创建生产上传状态或成功日志。

## 固定处理合同

- 裁切上限：上 9%、下 15%、左 10%、右 10%。
- WebP：`quality=90`、`method=0`。
- 输入源 URL：`https://pornstar-data.mikolab.bid/{post_id}/{image_index}.webp`。
- 检测 CSV：至少包含 `custom_id`、`has_watermark`、`bboxes`。
  - `custom_id` 为 `{post_id}_{image_index}`；策略只读取每个 post 的 0、1 号检测样本。
  - `has_watermark` 使用严格布尔值。
  - `bboxes` 为 JSON 列表，单框格式 `[ymin,xmin,ymax,xmax]`，坐标归一化到 `[0,1]`；无框必须显式为 `[]`。
- metadata Parquet：包含 `post_id`（兼容 `id`/`postid`）和 `downloaded_count`（兼容 `download_count`）；管线据此处理索引 `0..downloaded_count-1`。

## 32 核并发档

- post workers / inflight：12 / 24。
- download workers / inflight：256 / 1024。
- process workers / inflight：30 / 120。
- upload workers / inflight：256 / 1024。
- HTTP / R2 连接池：512 / 512。
- 下载连接/读取超时：2 秒 / 12 秒；下载和上传均重试 4 次。
- 文件描述符上限：65535。

该档位给系统保留 2 个 CPU 核，并通过全局 inflight 控制内存；正式 canary 后再依据 CPU、错误率、R2 429/5xx 和吞吐做单变量调整。

## 凭据处理

共享凭据文件同时包含人读标签和标准 `R2_*` 环境变量，不能直接被 Bash `source`。部署增加 `verda_cut_launcher.py`，只筛选五个必需的白名单字段后再解析，并从实际 `R2_BUCKET`、`R2_ENDPOINT` 派生独立确认变量；`POST_CROP_EXPECTED_R2_PREFIX` 固定为 `cut`。远端凭据文件权限为 `0600 root:root`，未进入 Git。

## 路径与运行

- 检测 CSV：`/opt/pornpics-cut-700w/input/watermark_detection.csv`
- metadata Parquet：`/opt/pornpics-cut-700w/input/post_metadata.parquet`
- 非敏感配置：`/opt/pornpics-cut-700w/config/runtime.env`
- 凭据：`/opt/pornpics-cut-700w/secrets/r2.env`
- 启动入口：`/opt/pornpics-cut-700w/run.sh`
- 断点状态：`/opt/pornpics-cut-700w/state/post_crop_uploaded_state.jsonl`
- 成功/失败/裁切日志：`/opt/pornpics-cut-700w/logs/`

正式运行前必须为不可变输入快照指定稳定且唯一的 `run_id`。建议先执行：

```bash
/opt/pornpics-cut-700w/run.sh \
  --run-id pornpics-cropped-v1-YYYYMMDD-v1 \
  --max-posts 100
```

确认 canary 后，使用同一个 `run_id` 去掉 `--max-posts` 继续全量。状态 token 绑定目标桶、endpoint、run 指纹和对象键；同批次重启会跳过已经成功记录的键。

## 审计记录

- Git bundle 完整性验证通过，目标机检出精确提交。
- 远端测试：`109 passed`。
- Python 语法检查通过。
- 启动器 `--help` 无 stderr 告警。
- R2 只读 `head_bucket` 通过。
- 合成的 1-post dry-run 通过，运行日志确认并发、裁切上限和目标 prefix。
- 直接代码探针确认：`quality=90 method=0 caps=0.09/0.15/0.10/0.10 key=cut/12345/7.webp`。
- 正式输入文件、正式状态文件、正式成功日志及生产管线进程均不存在，因此部署处于安全待命状态。

## 上传完成语义

每次 `put_object` 成功后才追加 success JSONL 和 state JSONL。success 记录包含 post、图片索引、对象键、字节数、是否实际裁切、桶、目标身份、run ID 和 run 指纹；state 还包含 endpoint，用于安全断点续跑。失败会写入 failed JSONL，裁切决策写入 crop JSONL。退出码 `0` 表示本轮无失败，`1` 表示输入/配置/目标预检失败，`2` 表示存在图片或 post 处理失败。

这里的“上传完成”表示 R2 SDK 的 `put_object` 已成功返回并已持久化到本地 JSONL；管线不会对每个对象再执行 `HEAD/GET` 内容校验。如需端到端完整性证明，应在全量结束后单独运行目标桶对象审计。
