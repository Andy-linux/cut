# MediaPics cut_700w R2 批量运行手册

## 结论与固定合约

本管线适用于 MediaPics 这类水印集中在画幅四周、同一 post 内位置规律较强、需要控制检测成本的大批量数据。生产裁切策略保持 cut_700w 不变：上 9%、下 15%、左 10%、右 10%。

上传对象必须满足以下合约：

- 目标由 `R2_ENDPOINT + R2_BUCKET + POST_CROP_UPLOAD_KEY_PREFIX` 唯一确定。
- 三项实际值必须分别等于 `POST_CROP_EXPECTED_R2_ENDPOINT + POST_CROP_EXPECTED_R2_BUCKET + POST_CROP_EXPECTED_R2_PREFIX`。
- MediaPics 裁切对象 key 固定为 `cut/{post_id}/{image_index}.webp`。
- 未裁切的源 WebP 直接复用原字节；其他格式和实际裁切图统一编码为 WebP，Content-Type 固定为 `image/webp`。
- 状态命中同时绑定 endpoint/account、bucket 和完整 key，不能跨桶或跨前缀复用。

历史 cut_700w 日志使用的 key 也是 `cut/{post_id}/{image_index}.webp`。旧状态只有 `post_id/image_index/upload_key`，没有 endpoint/bucket，因此新版默认不信任其目标归属。

## 裁切与取信逻辑

1. 检测 CSV 只保留每个 post 的 0、1 号图。
2. `has_watermark=false` 或 bbox 为空的样本不参与裁切推断。
3. bbox 按 `[ymin, xmin, ymax, xmax]` 读取并裁到 `[0,1]`；当前 CSV 入口不保留检测模型原始 score，进入策略时每个有效 bbox 的 score 为 `1.0`。
4. 两张样本各自搜索候选切法，先比较有效水印完整移除率，再比较有效移除率；近似持平时依次比较更少裁切面积、更少刀数、更少总边长像素、策略得分，最后按 `bottom -> top -> left -> right` 固定顺序消歧。
5. 每个方向取两张样本在 1536 规范空间中的较大裁切像素；低于 1% 的方向噪声被过滤，再受上 9%、下 15%、左 10%、右 10% 限制。
6. 统一策略按每张目标图的尺寸和横竖关系投影到同 post 全部图片。单个有效样本的置信度最高为 medium；最终单图置信度由策略可靠度 60% 与方案得分 40% 合成。

这不是“取两张图中的最高像素比例直接套给全部图片”，而是“按方向取规范像素大值，再按目标图尺寸换算”。

## 生产配置闸门

复制 `.env.example` 为本地 `.env` 后，至少核对以下非敏感字段；凭据仍只保存在本地 `.env`：

```dotenv
POST_CROP_POLICY_PRESET=cut_700w
POST_CROP_UPLOAD_KEY_PREFIX=cut
POST_CROP_EXPECTED_R2_PREFIX=cut

R2_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
POST_CROP_EXPECTED_R2_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
R2_BUCKET=<target-bucket>
POST_CROP_EXPECTED_R2_BUCKET=<target-bucket>
```

任何确认值缺失或不匹配，程序都会在下载/上传前退出。启动日志会打印 endpoint、bucket、prefix、目标摘要和 9/15/10/10 上限，不打印 access key 或 secret。

## 推荐运行顺序

1. 先执行语法、单测和帮助检查：

   ```bash
   python -m pytest -q
   python -m py_compile wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
   python post_crop_pipeline.py --help
   ```

2. 对同一份 CSV/parquet 执行 dry-run。dry-run 会加载检测和 metadata、校验所有候选 post_id/key，但不下载、不裁切、不上传，也不使用历史状态：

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
5. 只有 canary 通过后，才复用同一确认配置和正式状态路径启动全量。不要在 canary 与正式运行之间修改 endpoint、bucket、prefix 或输入 metadata。

## 旧状态与恢复

- 默认：旧记录缺少 `destination_id`，全部忽略。这是防止跨桶误跳过的安全行为，但若指向已经完成过的旧任务，会产生重传成本。
- 同一已核验目标续跑：先确认旧日志中的 key 全部属于当前 `cut/` 前缀，并确认目标 endpoint/bucket 正确，再显式传 `--adopt-legacy-state`。程序只采用能由记录内 `post_id + image_index` 精确重建为当前 key 的旧记录；其他记录仍忽略。
- 新目标、换桶、换账号或换前缀：不得使用 `--adopt-legacy-state`，应使用新的状态文件。
- `--force` 会覆盖当前确认目标下的相同 key，并与 `--adopt-legacy-state` 互斥。

## 已审计的批量风险

| 风险 | 原行为 | 当前保护 | 批量影响 |
|---|---|---|---|
| 换桶/换前缀后误跳过 | 状态只看 post_id + image_index | 状态绑定 endpoint、bucket、完整 key | 避免假完成；旧状态默认会重传 |
| 环境变量串用导致错桶 | 只要求 R2 变量存在 | endpoint/bucket/prefix 三重独立确认 | 配置不匹配时全批次零上传 |
| key 变形/路径注入 | prefix/post_id 未严格校验 | 固定 key 生成器与全量 post_id 预检 | 任一非法候选会在下载前阻断整批 |
| JPEG 冒充 WebP | 不裁切分支原样上传但固定 `.webp` | 非 WebP 统一转码；WebP 无损 fast path | MediaPics 原 WebP 不增加编码成本 |
| EXIF 横竖尺寸不一致 | 规划读原始尺寸，worker 才旋转 | 规划与输出统一先应用 EXIF | 避免旋转图按错误方向裁切 |
| 检测/metadata 重复冲突 | 最后一行静默覆盖 | 相同值去重，冲突值整批失败 | 防止样本与图片数量被输入顺序改变 |
| 千万级状态 token 变大 | 目标信息若直接拼接会放大内存 | 16-byte BLAKE2b 摘要 | 保持目标绑定且控制集合内存 |
| 百万 post 一次提交 | 为每个 post 预创建 Future | `POST_CROP_POST_MAX_INFLIGHT` 有界窗口 | Future 内存从 O(全量 post) 降为 O(窗口) |
| inflight 被 post 并发倍增 | 三阶段上限再乘 post_workers | 配置值作为全局上限并均摊到 post | 示例峰值由 49,152/8,064/49,152 限制为 4,096/672/4,096 |
| metadata 全列载入 | 先读完整 parquet 再保留两列 | schema 预读后只加载 post_id 与 downloaded_count | 避免 categories/tags/URL 等大列占用内存 |

`put_object` 成功仍以 R2 S3 API 返回无异常为准，没有为每张图额外执行 `head_object`，避免把 API 次数和成本翻倍。生产正确性通过目标确认、确定性 key、追加日志和 canary 抽查保证。
