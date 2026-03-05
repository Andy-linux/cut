# watermark-crop-pipeline

一个用于图片水印裁切与上传的 Python 脚本集合，核心是“按 post 统一推断裁切策略，再批量处理图片”。

## 主要脚本

- `post_crop_pipeline.py`：主流程脚本（检测结果 + 元数据 -> 下载 -> 裁切 -> 上传 R2）。
- `wm_crop_policy.py`：裁切策略模块（post 级策略推断、单图裁切规划）。
- `wds_r2_pipeline.py`：**参考脚本**，用于 WebDataset tar 到 R2 的处理链路示例，不作为当前主裁切流程入口。

## 快速开始

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -U pip
python -m pip install pillow pandas requests python-dotenv boto3 botocore tqdm pyarrow
```

## 环境变量（R2）

在 `.env` 中配置：

- `R2_ACCOUNT_ID`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_BUCKET`
- `R2_ENDPOINT`（可选）

## 使用方式

先看帮助：

```bash
python post_crop_pipeline.py --help
```

示例（先 dry-run）：

```bash
python post_crop_pipeline.py \
  --csv-path /path/to/detection.csv \
  --metadata-parquet /path/to/metadata.parquet \
  --base-url-template "https://example.com/{post_id}/{image_index}.jpg" \
  --dry-run
```

## 常用校验

```bash
python -m py_compile wm_crop_policy.py post_crop_pipeline.py wds_r2_pipeline.py
python post_crop_pipeline.py --help
python wds_r2_pipeline.py --help
```

## 说明

- 产物与运行日志通常是本地运行态文件，不建议提交到仓库。
- 不要在未验证参数和凭据前直接跑生产规模上传任务。
