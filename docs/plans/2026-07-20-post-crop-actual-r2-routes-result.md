# Post Crop Actual R2 Routes Result

日期：2026-07-20

## 实现结果

`post_crop_pipeline.py` 已增加显式逐图路由模式：

- 新参数：`--image-routes-parquet`
- 新环境变量：`POST_CROP_IMAGE_ROUTES_PARQUET`
- 候选 post 仍由检测 CSV 定义。
- 运行前完整扫描路由清单，要求所有候选 post 均被覆盖。
- 每张图片直接使用清单内最终 `source_url`，同一 post 可跨多个 R2 域名。
- 图片处理和上传保留原始 canonical `image_index`，不再由
  `downloaded_count` 猜测或重编号。
- 目标 key 固定为 `cut/{post_id}/{image_index}.webp`。
- 任一 canonical 图片缺少实际 HTTP 200 URL 时，该 post 本轮零下载、零上传。
- 旧 metadata + URL template 模式继续保留。
- run fingerprint 升级到 `post_crop_run_v2`，显式绑定路由 Parquet 文件身份。

`prepare_post_crop_routes.py` 从最终 inventory 生成最小、排序、可流式读取的
路由 Parquet。准备阶段会拒绝重复 identity、非法图片身份、非 HTTP 200
已选 URL、状态不一致和覆盖已有输出。

## 权威输入

```text
F:\mikomiko\2.5数据收集\pornpics二次探索\out\
  pornpics_full_metadata_inventory_20260715\
  image_actual_r2_url.parquet
```

该表是 `(post_id,image_index)` 一图一行的最终版本，`actual_r2_url` 为
最终选择的实际 R2 URL。

## 真实路由产物

```text
F:\mikomiko\cut-codex-r2-audit\input\
  pornpics_post_image_routes_20260715.parquet

F:\mikomiko\cut-codex-r2-audit\input\
  pornpics_post_image_routes_20260715.manifest.json
```

Parquet：

- 字节数：99,086,477
- SHA-256：`23ba836ad28504d261788a3c4b39aed712b3d42fe559e2eea549b0dade5a835e`
- image identity：27,606,303
- 有实际 HTTP 200 URL：27,603,355
- 缺 URL 图片：2,948
- 有 canonical 图片的 post：1,563,209
- 全图片 URL 完整 post：1,562,235
- 至少一张缺 URL post：974

有实际 URL 的图片来源：

| location | image | post |
|---|---:|---:|
| `pornstar_primary` | 25,025,821 | 1,414,991 |
| `porn_channel` | 1,548,387 | 86,203 |
| `bbls` | 978,581 | 59,785 |
| `fvck` | 46,766 | 3,192 |
| `model` | 3,800 | 566 |

## 与 Gemini 标注集合对账

- Gemini 已标注 post：1,563,150
- 路由清单未覆盖的已标注 post：0
- 已标注但至少一张源图缺实际 URL 的 post：915
- 因此多桶修复后，不考虑标注失败时，最多可处理 1,562,235 个已标注 post。

原先按固定
`https://pornstar-data.mikolab.bid/{post_id}/{image_index}.webp`
筛掉的 144,329 个路由不兼容 post，不需要重新标注；新模式会按实际逐图 URL
处理。仍需隔离的是 inventory 本身缺 URL 的 915 个已标注 post，以及尚未完成
Gemini 恢复标注的 post。

## 独立验证

- 路由输出与权威源表 identity 差异：0 / 0
- URL、location、状态、HTTP code 字段差异：0
- 路由 identity 重复：0
- 全表 PyArrow 流式排序/状态预检：通过
- 本机完整路由预检耗时约 121 秒
- `ruff check`：通过
- `python -m pytest -q`：121 passed
- `python -m py_compile prepare_post_crop_routes.py post_crop_pipeline.py`：通过

本次没有启动生产下载、裁切或 R2 上传。
