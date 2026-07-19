# Verda 16C cut_700w 部署记录

## 结果

- 目标机：`86.38.238.33`，主机名 `pornpics-cut02-fin-02`。
- 资源：16 vCPU、62 GiB RAM、根盘约 116 GiB，部署时可用约 89 GiB。
- 隔离目录：`/opt/pornpics-cut-700w`。
- GitHub 分支：`codex/pornpics-r2-audit`。
- 目标桶：`pornpics-cropped-v1`。
- 对象键：`cut/{post_id}/{image_index}.webp`。
- 当前状态：待命；没有正式输入、生产状态、成功日志或裁切管线进程。

## 固定处理合同

- 裁切上限：上 9%、下 15%、左 10%、右 10%。
- WebP：`quality=90`、`method=0`。
- 下载 URL：`https://pornstar-data.mikolab.bid/{post_id}/{image_index}.webp`。
- 检测 CSV：`custom_id`、`has_watermark`、`bboxes`；策略读取每个 post 的 0、1 号样本。
- metadata Parquet：`post_id`、`downloaded_count`；处理索引为 `0..downloaded_count-1`。

## 16 核并发档

- post workers / inflight：8 / 16。
- download workers / inflight：192 / 768。
- process workers / inflight：14 / 56。
- upload workers / inflight：192 / 768。
- HTTP / R2 连接池：384 / 384。
- 文件描述符上限：65535。
- 下载连接/读取超时：2 秒 / 12 秒；下载与上传重试均为 4 次。

14 个裁切进程给系统保留 2 个 CPU 核；下载和上传使用线程并发，通过全局 inflight 控制内存。62 GiB 内存足够该有界配置，图片不落本地完整缓存。

## 远端文件

- 应用：`/opt/pornpics-cut-700w/app`
- 虚拟环境：`/opt/pornpics-cut-700w/.venv`
- 检测 CSV：`/opt/pornpics-cut-700w/input/watermark_detection.csv`
- metadata Parquet：`/opt/pornpics-cut-700w/input/post_metadata.parquet`
- 非敏感配置：`/opt/pornpics-cut-700w/config/runtime.env`
- R2 凭据：`/opt/pornpics-cut-700w/secrets/r2.env`
- 启动入口：`/opt/pornpics-cut-700w/run.sh`
- 断点状态：`/opt/pornpics-cut-700w/state/post_crop_uploaded_state.jsonl`
- 日志目录：`/opt/pornpics-cut-700w/logs`

凭据文件为混合的人读说明和 `.env` 内容，继续由 `verda_cut_launcher.py` 只筛选白名单 `R2_*` 字段。权限为 `0600 root:root`，不进入 Git。启动器从实际目标派生期望桶和 endpoint，并固定 prefix 为 `cut`。

## 系统依赖差异

该机器初始缺少 `python3.12-venv`，导致 `ensurepip` 不可用。确认根因后安装 Ubuntu 官方 `python3.12-venv` 包，并用 `python3 -m venv --clear` 重建虚拟环境；未修改其他服务。

## 验证

- Git bundle 完整性验证通过。
- 远端完整测试：`109 passed`。
- Python 语法检查通过。
- 启动器 `--help` 无 stderr。
- R2 只读 `head_bucket` 通过。
- 代码合同探针：`quality=90 method=0 caps=0.09/0.15/0.10/0.10 key=cut/12345/7.webp`。
- 合成 1-post dry-run 通过，确认实际并发为 post 8、download 192、process 14、upload 192。
- dry-run 上传成功计数为 0，没有写入 R2。
- 默认 `POST_CROP_RUN_ID` 为空，正式输入不到位时保持安全待命。

## 启动方式

输入到位后先执行：

```bash
/opt/pornpics-cut-700w/run.sh \
  --run-id pornpics-cropped-v1-YYYYMMDD-v1 \
  --max-posts 100
```

确认 canary 后，保持相同 `run-id` 并去掉 `--max-posts` 启动全量。只有 R2 `put_object` 成功返回后才追加 success 和 state JSONL；断点身份绑定目标、run 指纹和对象键。每对象不会额外执行 `HEAD/GET`，全量端到端校验应作为独立审计步骤运行。
