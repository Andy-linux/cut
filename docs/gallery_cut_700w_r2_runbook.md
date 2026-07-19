# MediaPics cut_700w R2 批量运行手册

## 结论与固定合约

本管线适用于 MediaPics 这类水印集中在画幅四周、同一 post 内位置规律较强、需要控制检测成本的大批量数据。生产裁切策略保持 cut_700w 不变：上 9%、下 15%、左 10%、右 10%。

上传对象必须满足以下合约：

- 目标由 `R2_ENDPOINT + R2_BUCKET + POST_CROP_UPLOAD_KEY_PREFIX` 唯一确定。
- 批次由 `POST_CROP_RUN_ID` 和输入/策略指纹唯一约束；新的逻辑输入批次必须换 run ID，同一批次续跑必须保持不变。
- 三项实际值必须分别等于 `POST_CROP_EXPECTED_R2_ENDPOINT + POST_CROP_EXPECTED_R2_BUCKET + POST_CROP_EXPECTED_R2_PREFIX`。
- MediaPics 裁切对象 key 固定为 `cut/{post_id}/{image_index}.webp`。
- `image_index` 是最终 inventory 的原始 canonical index，不按图片数量重编号。
- 下载必须优先使用逐图路由清单中的实际 HTTP 200 R2 URL；同一 post 可以跨桶。
- 未裁切的源 WebP 直接复用原字节；其他格式和实际裁切图统一使用 `quality=90, method=0` 编码为 WebP，Content-Type 固定为 `image/webp`。
- 状态命中同时绑定 endpoint/account、bucket、run 指纹和完整 key，不能跨桶、跨前缀或跨输入批次复用。
- 旧完成清单中的目标 key 是不可覆盖集合；即使使用 `--force`，这些 key 也不会重新编码或上传。

历史 cut_700w 日志使用的 key 也是 `cut/{post_id}/{image_index}.webp`。旧状态只有 `post_id/image_index/upload_key`，没有 endpoint/bucket，因此新版默认不信任其目标归属。

本轮使用已经终审完成的 `completed_cut_manifest.parquet` 作为独立权威旧完成清单。管线在创建下载和上传客户端前核对清单 SHA-256、行数、identity 唯一性，以及每行 `new_r2_key == cut/{post_id}/{image_index}.webp`。清单命中的 key 始终保留；如果命中的 0/1 号图仍是剩余兄弟图的策略样本，只允许读取源图参与推断，不会重新写回该 key。

## 裁切与取信逻辑

1. 检测 CSV 只保留每个 post 的 0、1 号图。
2. `has_watermark=false` 或 bbox 为空的样本不参与裁切推断。
3. bbox 按 `[ymin, xmin, ymax, xmax]` 读取并裁到 `[0,1]`；当前 CSV 入口不保留检测模型原始 score，进入策略时每个有效 bbox 的 score 为 `1.0`。
4. 两张样本各自搜索候选切法，先比较有效水印完整移除率，再比较有效移除率；近似持平时依次比较更少裁切面积、更少刀数、更少总边长像素、策略得分，最后按 `bottom -> top -> left -> right` 固定顺序消歧。
5. 每个方向取两张样本在 1536 规范空间中的较大裁切像素；低于 1% 的方向噪声被过滤，再受上 9%、下 15%、左 10%、右 10% 限制。
6. 统一策略按每张目标图的尺寸和横竖关系投影到同 post 全部图片。单个有效样本的置信度最高为 medium；最终单图置信度由策略可靠度 60% 与方案得分 40% 合成。

这不是“取两张图中的最高像素比例直接套给全部图片”，而是“按方向取规范像素大值，再按目标图尺寸换算”。

## 完整 post 与逐图下载路由

本批权威来源为：

```text
.../gallery_full_metadata_inventory_20260715/image_actual_r2_url.parquet
```

它按 `(post_id,image_index)` 一图一行，`actual_r2_url` 是最终选中的实际
HTTP 200 URL。先在持有 inventory 的机器生成排序快照：

```bash
python prepare_post_crop_routes.py \
  --source "/path/to/gallery_full_metadata_inventory_20260715/image_actual_r2_url.parquet" \
  --output input/gallery_post_image_routes_20260715.parquet \
  --manifest input/gallery_post_image_routes_20260715.manifest.json
```

准备脚本保留所有 canonical identity，包括没有可用 URL 的行；这使下游能
明确隔离不完整 post，而不是误把部分图片当成完整 post。输出按数值
`post_id`、原始 `image_index` 排序，供裁切管线有界流式读取。

需要下载和裁切的完整 post 集合定义为：

```text
检测 CSV 的 post 集合 ∩ 逐图路由清单覆盖集合
```

程序要求检测 CSV 内选中的每个 post 都被路由清单覆盖，否则在创建下载客户端
和上传客户端前整批退出。对已覆盖 post，只要任一 canonical 图片没有已确认
HTTP 200 的 `source_url`，该 post 本轮零下载、零上传。非连续 index 不再通过
`downloaded_count -> range(N)` 猜测，而是按清单显式 index 处理。

最终上传仍统一为：

```text
cut/{post_id}/{原始 image_index}.webp
```

不使用源图片扩展名，也不把源桶路径带入目标 key。

## 生产配置闸门

复制 `.env.example` 为本地 `.env` 后，至少核对以下非敏感字段；凭据仍只保存在本地 `.env`：

```dotenv
POST_CROP_POLICY_PRESET=cut_700w
POST_CROP_RUN_ID=gallery-cut-700w-YYYYMMDD-v1
POST_CROP_IMAGE_ROUTES_PARQUET=/mnt/gallery_post_image_routes_20260715.parquet
POST_CROP_COMPLETED_MANIFEST_PARQUET=/mnt/completed_cut_manifest.parquet
POST_CROP_EXPECTED_COMPLETED_MANIFEST_SHA256=75d4c73b02d69c0713960a0da560df6e08674eb444026868d55a2ed418ce956f
POST_CROP_EXPECTED_COMPLETED_MANIFEST_ROWS=6436400
POST_CROP_UPLOAD_KEY_PREFIX=cut
POST_CROP_EXPECTED_R2_PREFIX=cut

R2_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
POST_CROP_EXPECTED_R2_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
R2_BUCKET=<target-bucket>
POST_CROP_EXPECTED_R2_BUCKET=<target-bucket>
```

任何确认值缺失或不匹配，程序都会在下载/上传前退出。启动日志会打印 endpoint、bucket、prefix、目标摘要、run ID/run 指纹和 9/15/10/10 上限，不打印 access key 或 secret。run 指纹还绑定检测 CSV、逐图路由和旧完成清单的文件 identity、独立 SHA/行数确认、裁切上限及 WebP 编码配置；运行期间必须把输入视为只读快照。

## 推荐运行顺序

1. 先执行语法、单测和帮助检查：

   ```bash
   python -m pytest -q
   python -m py_compile wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
   python post_crop_pipeline.py --help
   ```

2. 对同一份检测 CSV/路由 Parquet/旧完成清单执行 dry-run。dry-run 会加载检测、完整扫描并校验路由、完整验证旧清单、校验所有候选 post_id/key，但不下载、不裁切、不上传，也不使用本轮历史状态：

   ```bash
   python post_crop_pipeline.py --dry-run --max-posts 100
   ```

3. 使用全新的 canary 状态/日志目录，上传少量 post：

   ```bash
   python post_crop_pipeline.py --max-posts 100 \
     --state-file output/canary/post_crop_uploaded_state.jsonl \
     --success-log output/canary/post_crop_success.jsonl \
     --failed-log output/canary/post_crop_failed.jsonl \
     --crop-log output/canary/post_crop_croplog.jsonl
   ```

4. 对 canary 做四项核验：目标桶正确；所有 key 匹配 `^cut/[^/]+/[0-9]+\.webp$`；对象可解码为 WebP；同一 `post_id/image_index` 在 success、state、crop log 中能一一对齐。
5. 只有 canary 通过后，才复用同一确认配置和正式状态路径启动全量。不要在 canary 与正式运行之间修改 endpoint、bucket、prefix、run ID 或输入快照。

进程退出码：`0` 表示全批成功，`1` 表示参数、输入或目标预检失败，`2` 表示运行中至少一张图片失败。调度器必须按退出码判定任务状态，不能只看进程是否启动过。

## 旧状态与恢复

- 默认：旧记录缺少 `destination_id` 或 `run_fingerprint`，全部忽略。这是防止跨桶或跨批次误跳过的安全行为，但若指向已经完成过的旧任务，会产生重传成本。
- 同一已核验目标、同一输入批次续跑：先确认旧日志中的 key 全部属于当前 `cut/` 前缀，确认 endpoint/bucket 和输入快照均一致，再显式传 `--adopt-legacy-state`。程序只采用能由记录内 `post_id + image_index` 精确重建为当前 key、且已存在的目标/run 字段不冲突的旧记录；其他记录仍忽略。
- 新目标、换桶、换账号、换前缀或换逻辑批次：不得使用 `--adopt-legacy-state`，应使用新的 run ID；目标变更时同时使用新的状态文件。
- `--force` 只忽略本轮 state；它仍然不能绕过旧完成清单，不会覆盖已迁入新桶的旧 700w key。它与 `--adopt-legacy-state` 互斥。

## 已审计的批量风险

| 风险 | 原行为 | 当前保护 | 批量影响 |
|---|---|---|---|
| 换桶/换前缀/换批次后误跳过 | 状态只看 post_id + image_index | 状态绑定 endpoint、bucket、run 指纹、完整 key | 避免假完成；旧状态默认会重传 |
| 环境变量串用导致错桶 | 只要求 R2 变量存在 | endpoint/bucket/prefix 三重独立确认 | 配置不匹配时全批次零上传 |
| key 变形/路径注入 | prefix/post_id 未严格校验 | 固定 key 生成器与全量 post_id 预检 | 任一非法候选会在下载前阻断整批 |
| JPEG 冒充 WebP | 不裁切分支原样上传但固定 `.webp` | 非 WebP 统一转码；WebP 无损 fast path | MediaPics 原 WebP 不增加编码成本 |
| EXIF 横竖尺寸不一致 | 规划读原始尺寸，worker 才旋转 | 规划与输出统一先应用 EXIF | 避免旋转图按错误方向裁切 |
| 检测/metadata 重复冲突 | 最后一行静默覆盖 | 相同值去重，冲突值整批失败 | 防止样本与图片数量被输入顺序改变 |
| 检测坏行静默当无水印 | 未知布尔值或坏 bbox 会退化为空 | 严格解析并校验标志/bbox 一致性；受影响 post 隔离 | 该 post 零下载、零上传并计失败，其余有效 post 继续 |
| 必需样本失败后仍推断 | 检测为有水印的 0/1 样本下载失败会退化成单样本/零样本策略 | 任一参与推断的必需策略样本不可用则该 post 零上传 | 避免同 post 全图按残缺证据错误裁切 |
| 运行失败仍返回成功码 | 主流程异常计数不影响进程码 | 预检失败返回 1，图片失败返回 2 | 调度器可正确阻断后续阶段 |
| 千万级状态 token 变大 | 目标信息若直接拼接会放大内存 | 16-byte BLAKE2b 摘要 | 摘要本体紧凑；但 CPython set 仍约 80–90 bytes/条，1000 万条约 0.8–0.9 GiB |
| 百万 post 一次提交 | 为每个 post 预创建 Future | `POST_CROP_POST_MAX_INFLIGHT` 有界窗口 | Future 内存从 O(全量 post) 降为 O(窗口) |
| inflight 被 post 并发倍增、permit 泄漏或 orphan Future | 三阶段上限再乘 post_workers，异常路径可能遗失 permit/遗留任务 | post_workers 受最小全局阶段上限约束，阶段窗口按 post 均摊；post 退出会 cancel/drain 余下 Future | 示例提交窗口总和不超过 4,096/672/4,096，异常不再死锁或带着旧任务进入下一 post |
| metadata 全列载入 | 先读完整 parquet 再保留两列 | schema 预读后只加载 post_id 与 downloaded_count | 避免 categories/tags/URL 等大列占用内存 |
| 多桶图片按单域模板猜 URL | 所有图片拼成同一个 hostname/path | 从最终 inventory 生成逐图实际 URL 路由，按 post 流式读取 | 混合桶和非标准源路径不会再下载错图 |
| 非连续 index 被 `range(downloaded_count)` 重编号 | 可能请求不存在的 index 并把图片写错 key | 下载与上传都使用清单原始 image_index | 目标 key 与 canonical identity 一一对应 |
| 缺 URL post 部分上传 | 只处理能拼出/下载到的图片 | 缺任一实际 HTTP 200 URL 时整 post 零上传 | 避免目标桶出现不完整 post |
| 千万行日志逐条开关文件 | 每条 append 都重新 open/close | 持久 writer；success/crop/state 每 100 条 flush，failed 每条 flush | 显著降低文件系统调用；硬崩溃最多使约 99 条状态安全重传，不会换 key |

`put_object` 成功仍以 R2 S3 API 返回无异常为准，没有为每张图额外执行 `head_object`，避免把 API 次数和成本翻倍。生产正确性通过目标确认、确定性 key、追加日志和 canary 抽查保证。

## 仍需按数据规模观察的边界

- 检测样本表和状态 token 集合仍在内存中常驻；逐图 URL 通过排序 Parquet 按 post 流式读取，不把 2760 万 URL 全量放进 Python 字典。1000 万条状态仅集合约需 0.8–0.9 GiB，此外还要计入检测对象和 Python 开销；全量前应以真实文件做 RSS canary。
- 单个 post 会先把该 post 待处理图片的压缩字节保存在 `image_bytes_map`，裁切编码时还有短时解码内存。MediaPics 常规 post 数量较小时可控，但超长 post 的长尾会放大 `post_workers` 倍的峰值；应先统计最大 `downloaded_count`，并用长尾 post 做 canary，必要时下调 `POST_CROP_POST_WORKERS`。
- 每张上传成功不额外执行 `head_object`，因此不能在零额外 API 成本下证明远端读回一致。canary 必须抽样下载、检查 WebP magic/解码和 key；若任务要求逐对象强校验，需要另开校验阶段并接受额外 R2 请求成本。
- run 指纹使用文件身份而非全文件内容哈希，目标是以低成本阻止常见跨批次误复用。输入文件必须只读、run ID 必须随逻辑批次更换；如果上游会原位改写且保留大小/时间戳，应先生成不可变快照或内容 manifest。以后若修改取信、候选排序或投影算法，即使文件不变，也必须使用新的 run ID（并同步升级代码内指纹版本），避免同一次续跑混用两套像素结果。

## 真实检测输入兼容检查（2026-07-15，只读）

对 `watermark_detect_media_items_001.csv` 的 1,198,980 行做了流式结构检查：1,190,304 行可按严格规则解析；8,676 行的 `has_watermark/bboxes` 为空，涉及 7,646 个 post，其中 6,616 个 post 还有另一张有效样本。这些空行不能视为“无水印”，新版会隔离受影响 post，其他有效 post 仍可继续。

输入快照必须保持不变。如果后续补齐这 7,646 个 post，不要原位修改已运行的 CSV；应生成只含修复 post 的 delta CSV，使用新的 `POST_CROP_RUN_ID` 和新的 run 指纹运行。否则整份 CSV 身份变化会让旧状态安全失配，造成有效对象重传。
