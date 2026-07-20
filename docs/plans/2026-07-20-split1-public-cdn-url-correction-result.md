# Split1 公开 CDN URL 修正结果

完成时间：2026-07-20。

## 结论

正式 split1 交付包已经切换到公开 CDN URL：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720`

唯一主表：

`pornpics_split1_cut_record_images_20260720.parquet`

`url` 字段固定为：

`https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/{post_id}/{image_index}.webp`

旧的 R2 S3 API 地址不再出现在主表或交付说明中。

## 影响边界

本次只改变交付层公开 URL：

- 没有重新裁切；
- 没有重新上传；
- R2 桶和 `cut/{post_id}/{image_index}.webp` key 不变；
- 12,705,312 个 image identity 不变；
- `image_name`、`category`、`post_tag` 不变；
- uploaded state、active completed manifest 和 6,480 张隔离集合不变。

错误原因是构建器把 R2 S3 API endpoint 当作公开 base URL。修正后构建器
只接受指定 CDN 根地址，避免以后重新生成时回退到 API URL。

## 正式主表

- 图片：12,705,312；
- post：702,538；
- 唯一 `(post_id,image_index)`：12,705,312；
- 唯一 URL：12,705,312；
- 符合指定 CDN URL：12,705,312；
- 含旧 `r2.cloudflarestorage.com` 域名：0；
- 文件大小：92,268,485 bytes；
- SHA-256：
  `ab825cb1bf9419767b11111c363225d1cd58cc7effb46ebad1c7f53a517025f0`。

与修正前正式主表全表对比：

- 新增 identity：0；
- 减少 identity：0；
- `image_name/category/post_tag` 字段差异：0；
- 非指定 CDN URL：0。

## HTTP 抽样

从候选主表按 identity hash 固定抽取 5 条并执行 HTTP GET：

- 5/5 返回 HTTP 200；
- 5/5 `Content-Type` 为 `image/webp`；
- 下载字节数均大于 0。

该检查只用于验证公开 CDN 路径合约，没有重新探测全部 12,705,312 个对象。

## Manifest 与说明

- `VALIDATION.json`：`passed`；
- Manifest 文件：13 个；
- Manifest 列表与实际文件集合一致；
- 13 个文件 size/SHA-256 全部一致；
- 交付目录只有一个 Parquet；
- README、SCHEMA 和 selection logic 均写明完整 CDN URL；
- 三份说明中的旧 API 域名出现次数：0。

## 旧包归档

错误公开 URL 的旧正式包已完整归档，没有删除：

`F:\mikomiko\2.5数据标注\输入名单\pornpics\_archive\split1_20260720_pre_public_cdn_url_20260720T2146`

