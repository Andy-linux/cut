# Split1/2/3 Authoritative Inventory Audit Plan

## 目标

以 `pornpics_full_metadata_inventory_20260715` 为唯一权威元数据源，不信任现有
builder validation，独立审计 split1、split2、split3 当前交付包是否还有 identity、
字段、标签、完成证据、URL、分片边界或包装错误。

## 权威口径

- 图片主键：`(post_id, image_index)`
- 图片名称与原始索引：`images.parquet`
- 逐图实际源路由状态：`image_actual_r2_url.parquet`
- category/tag：`post_labels.parquet`
- split 边界：三个执行 handoff 内四节点 `post_ids.txt` 的去重并集
- cut 完成证据：对应 split 的 uploaded state 与 active completed manifest
- 公开 URL：目标 CDN + `cut/{post_id}/{image_index}.webp`

## 审计步骤

1. 固定主表和三个交付文件的 schema、行数、SHA-256 与主键唯一性。
2. 从 handoff post 名单反向连接 `images.parquet`，重建每个 split 的完整图片集合。
3. 验证 split post 集合互斥，并核对主表覆盖、主表外 post、无图片 post 与异常 ID。
4. 从 `post_labels.parquet` 独立聚合 category/tag，检查值、去重、排序、空列表和
   大小写是否被错误改变。
5. 逐 identity 对照 `image_name`、`image_index`，重点检查 fallback、非连续 index、
   空名称和同 URL 多 identity。
6. 从 uploaded state 与 active completed manifest 独立重建应交付集合，核对主表
   多出、漏掉、完成证据重叠和路由不完整 post 的处理。
7. 检查三份交付之间的 post/identity/URL 交叉污染、URL 公式、旧域名和 R2 API
   endpoint 残留。
8. 分层抽样公开 CDN 和目标 R2；将 HTTP/CDN 瞬态错误与对象缺失分开。
9. 重新验证 Manifest、样本和 7z，保存机器可读证据、异常明细和技术审计报告。

## 完成标准

- 所有数量可从权威主表与独立完成证据重算。
- 每一项非零差异都有 identity 级明细和严重度。
- 明确区分设计内排除、已知主表稀疏与真实交付缺陷。
- 不因现有 `VALIDATION.json=passed` 直接判定安全。
