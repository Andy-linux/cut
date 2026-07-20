# Split1 与 first-batch 源 post ID 对账

对账对象为：

- 源主表：`pornpics_category_tag_cover_first_batch_hits_20260716.parquet`
- 回收名单：split1 四节点 `post_ids.txt` 合并集合

源主表图像粒度共 1,740,713 行、715,293 个唯一 post；回收 split1 共
702,847 个 post。交集为 702,847，回收集合没有源表之外的 post；源表独有
12,446 个 post，对应 26,738 条源图像行。换言之，split1 是源表 post 集合
的严格子集，不是 715,293 个源 post 的全量对齐。

检查还确认源 post_id 没有空值、首尾空白或非数字 ID；回收四节点名单自身
无重复。详细证据、样例和本地路径见回收目录中的
`post_id_alignment_against_first_batch_source_20260720.md`。

