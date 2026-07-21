# PornPics cut URL 404 诊断（2026-07-21）

## 结论

`post_id=10002758` 的裁切对象没有丢失，404 的原因是 split2、split3 交付
文件把旧源站域名误作为新目标桶的公开 base URL。

- 旧源站：`https://pornstar-data.mikolab.bid/`
- 新目标桶公开 CDN：
  `https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/`
- key 规则没有问题：`cut/{post_id}/{image_index}.webp`

## `10002758` 证据

split3 主表包含原始索引 0–19 共 20 张图。这 20 个 identity 都命中 active
completed manifest，且可以在早期 split3 uploaded-state 记录中找到。

对 20 个目标 key 做只读 R2 `HeadObject`：

- 20/20 返回成功
- Content-Type 均为 `image/webp`
- 对象最后修改时间为 2026-07-20 00:00 UTC 左右

公开 URL 对照：

- `pornstar-data.mikolab.bid/cut/10002758/{0..19}.webp`：20/20 为
  `404 text/html`
- `pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/cut/10002758/{0..19}.webp`：
  20/20 为 `200 image/webp`
- 目标 CDN 的 Content-Length 与 R2 `HeadObject` 一致

因此不是裁切、上传或 key 拼接失败，而是公开域名选错。

## 为什么表现为“部分 404”

旧源站域名仍保存较早的一批 cut 图片，所以某些相同 key 会返回 200；不在旧源站
集合中的新对象则返回 404。更需要注意的是，旧源站返回 200 也不代表内容等于新目标
桶。例如 `cut/10000082/0.webp`：旧源站响应大小与目标 R2/目标 CDN 不同，说明
同 key 可能指向旧版本图片。

所以不能只修复 404 行；split2、split3 中使用旧源站 base URL 的所有行都需要按
目标 CDN 重新生成 URL。

## 影响范围

- split1 主表使用目标 CDN，当前规则正确。
- split2 主表 5,509,014 行使用旧源站 base URL。
- split3 主表 8,825,193 行使用旧源站 base URL。
- split2 + split3 共 14,334,207 行需要重新生成 URL、Validation、Manifest、样本
  和 7z 包。

此处只完成只读诊断，没有修改现有交付文件、完成 manifest、R2 对象或上传状态。
