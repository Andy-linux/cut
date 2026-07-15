# MediaPics R2 Safe Crop Pipeline Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 锁定 cut_700w 的上 9%、下 15%、左 10%、右 10% 裁切上限，并让 MediaPics 大批量“下载—按 post 统一裁切—上传指定 R2 桶/key”流程对错桶、错 key、错误续跑和格式错标记采取失败关闭策略。

**Architecture:** 不改 `wm_crop_policy.py` 的检测取信、候选搜索、样本大值聚合和置信度公式，只新增回归测试锁定现状。安全修复集中在 `post_crop_pipeline.py`：把 R2 目标身份纳入续跑状态、严格校验目标桶与前缀、固定对象 key 合约、保证 `.webp` 对象始终是 WebP 字节，并在读取尺寸时统一应用 EXIF 方向。所有验证只使用本地单元测试和 dry-run，不触发生产上传。

**Tech Stack:** Python 3.12、pytest、Pillow、pandas、boto3/botocore、Cloudflare R2 S3 API。

---

## 目标数据合约

- 裁切策略：`CropConfig(max_cut_top_ratio=0.09, max_cut_bottom_ratio=0.15, max_cut_left_ratio=0.10, max_cut_right_ratio=0.10)`。
- 取信策略：只读取每个 post 的 0/1 号检测图；每张图独立求候选方案；按方向取两张样本在 1536 规范空间中的较大裁切像素；再投影到同 post 全部图片。
- R2 key：严格为 `{prefix}/{post_id}/{image_index}.webp`，MediaPics 生产前缀为 `cut`。
- 续跑身份：R2 endpoint/account + bucket + 完整 object key；旧版缺目标身份的状态记录不得跨目标复用。
- 输出格式：无论是否实际裁切，上传为 `.webp` 的对象都必须重新编码成有效 WebP，并使用 `image/webp`。

### Task 1: 锁定 cut_700w 策略基线

**Files:**
- Create: `tests/test_wm_crop_policy.py`
- Reference: `wm_crop_policy.py:125-218`
- Reference: `wm_crop_policy.py:256-461`
- Reference: `wm_crop_policy.py:651-701`

**Step 1: 添加基线回归测试**

覆盖四方向上限、`ordered_priority`、0/1 两样本方向大值聚合、单样本置信度最高为 medium。该任务是对已上线策略的特征锁定，不改生产算法。

**Step 2: 运行测试**

Run: `py -3.12 -m pytest tests/test_wm_crop_policy.py -q`
Expected: PASS。

**Step 3: Commit**

```bash
git add tests/test_wm_crop_policy.py
git commit -m "test: lock cut 700w crop policy"
```

### Task 2: 让续跑状态绑定真实 R2 目标

**Files:**
- Create: `tests/test_post_crop_pipeline.py`
- Modify: `post_crop_pipeline.py:643-780`
- Modify: `post_crop_pipeline.py:913-989`
- Modify: `post_crop_pipeline.py:1022-1049`
- Modify: `post_crop_pipeline.py:1232-1289`

**Step 1: 写失败测试**

测试同一 `post_id/image_index` 在 bucket、endpoint/account 或 prefix/key 改变后不能命中旧状态；旧状态中没有目标身份时默认不得跳过；同一目标的新版状态可以安全续跑。

**Step 2: 确认 RED**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "state" -q`
Expected: FAIL，证明当前状态 token 只含 post 与序号。

**Step 3: 最小实现**

为上传客户端暴露非敏感的 `destination_id`、`bucket`、`endpoint`；状态 token 改为“目标身份 + 完整 key”；成功/状态日志只新增字段，不删除或改名旧字段。旧状态记录计数告警并安全忽略。

**Step 4: 确认 GREEN**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "state" -q`
Expected: PASS。

### Task 3: 对目标桶、前缀和 key 规则失败关闭

**Files:**
- Modify: `post_crop_pipeline.py:206-425`
- Modify: `post_crop_pipeline.py:677-780`
- Modify: `.env.example:10-22`
- Modify: `README.md:20-59`
- Test: `tests/test_post_crop_pipeline.py`

**Step 1: 写失败测试**

覆盖：实际 `R2_BUCKET` 与 `POST_CROP_EXPECTED_R2_BUCKET` 不一致即退出；实际 prefix 与 `POST_CROP_EXPECTED_R2_PREFIX` 不一致即退出；拒绝空前缀、首尾斜杠、反斜杠、空路径段、`.`/`..` 段和含路径分隔符的 post_id；合法 key 必须精确为 `cut/<post_id>/<index>.webp`。

**Step 2: 确认 RED**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "destination or prefix or key" -q`
Expected: FAIL。

**Step 3: 最小实现**

新增显式期望桶/前缀配置和纯函数校验；非 dry-run 必须同时确认目标桶与前缀。启动日志打印 endpoint、bucket、prefix 和示例 key，但不打印凭据。`--force` 只允许覆盖当前已确认目标下的相同 key。

**Step 4: 确认 GREEN**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "destination or prefix or key" -q`
Expected: PASS。

### Task 4: 修复 WebP 格式和 EXIF 尺寸一致性

**Files:**
- Modify: `post_crop_pipeline.py:783-853`
- Modify: `post_crop_pipeline.py:1160-1197`
- Test: `tests/test_post_crop_pipeline.py`

**Step 1: 写失败测试**

输入 JPEG 且计划不裁切时，输出仍须可被 Pillow 识别为 WebP；裁切与不裁切都须应用 EXIF transpose；策略使用的尺寸与 worker 实际裁切方向一致。

**Step 2: 确认 RED**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "webp or exif" -q`
Expected: FAIL，当前不裁切分支会原样返回 JPEG 字节。

**Step 3: 最小实现**

统一解码、EXIF transpose、可选裁切、RGB 转换和 WebP 编码；抽出同一尺寸读取 helper 给样本与目标图共用。

**Step 4: 确认 GREEN**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "webp or exif" -q`
Expected: PASS。

### Task 5: 阻止重复输入静默覆盖

**Files:**
- Modify: `post_crop_pipeline.py:502-563`
- Test: `tests/test_post_crop_pipeline.py`

**Step 1: 写失败测试**

相同样本 key 的完全相同重复行允许去重；`has_watermark/bboxes` 冲突时失败。相同 post 的相同 `downloaded_count` 允许去重；计数冲突时失败。

**Step 2: 确认 RED**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "duplicate" -q`
Expected: FAIL，当前实现为最后一行静默覆盖。

**Step 3: 最小实现并确认 GREEN**

Run: `py -3.12 -m pytest tests/test_post_crop_pipeline.py -k "duplicate" -q`
Expected: PASS。

### Task 6: 文档化生产配置和批量运行闸门

**Files:**
- Modify: `.env.example`
- Modify: `README.md`
- Create: `docs/gallery_cut_700w_r2_runbook.md`

**Step 1: 写配置说明**

明确 9/15/10/10 不通过 env 临时调参；列出 expected bucket/prefix 双确认、key 示例、状态文件目标绑定、dry-run 只验证输入与 key 不下载、不上传、`--force` 覆盖语义，以及先小批 canary 再全量的操作顺序。

**Step 2: 检查无凭据**

Run: `git diff --check && git diff -- .env.example README.md docs/gallery_cut_700w_r2_runbook.md`
Expected: 无真实账号、access key、secret、token。

### Task 7: 全量验证、独立审查和交付

**Files:**
- Review: all changed files

**Step 1: Fresh verification**

Run:

```bash
py -3.12 -m pytest -q
py -3.12 -m py_compile wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
py -3.12 post_crop_pipeline.py --help
git diff --check
```

Expected: 全部通过，且没有真实上传。

**Step 2: 独立代码审查**

以 `origin/main` 为 base、当前分支 HEAD 为 head，检查 R2 目标绑定、key 注入/碰撞、状态迁移、WebP 字节契约和并发日志更新。修复所有高/中风险意见后重新执行 Step 1。

**Step 3: Commit and push**

```bash
git add post_crop_pipeline.py .env.example README.md docs tests
git commit -m "fix: harden gallery crop uploads"
git push -u origin codex/gallery-r2-audit
```

**Step 4: Draft PR**

PR 说明必须列出：裁切算法未变、9/15/10/10 已锁定；目标/key/状态/格式修复；测试命令；旧状态默认失效并会安全重传的运行影响；未执行生产上传。

---

## 2026-07-15 复审里程碑记录

- 裁切算法保持 cut_700w 原方案，上 9%、下 15%、左/右 10%，检测取信、两样本方向大值、候选排序和置信度未修改。
- 续跑身份升级为 endpoint/account + bucket + run/input 指纹 + 完整 key；新增严格检测解析、必需水印样本失败整 post 零上传、退出码 1/2、持久 JSONL writer、批量 flush 和异常 Future cancel/drain。
- 对真实 `watermark_detect_media_items_001.csv` 做只读流式检查：1,198,980 行中 1,190,304 行有效；8,676 个空检测结果涉及 7,646 个 post，现按 post 隔离而不再静默视为无水印。
- 保留的规模边界已写入 runbook：千万级状态集合内存、超长 post 的图片内存、无逐对象 `head_object`、输入必须为不可变快照；修复缺失检测应使用新 run ID 的 delta 批次。
