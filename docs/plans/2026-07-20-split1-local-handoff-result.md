# Split1 生产结果本地回收记录

日期：2026-07-20

`split_1_first_batch_hits` 四节点结果已回收到：

`D:\workspace\cut-codex-r2-audit\output\split1_execution_handoff_20260720T0850Z`

回收内容包括完整 uploaded state、success、failed、crop、run log、run
metadata、exit code、输入检测 CSV、post_ids 和分片 manifest。

验证结果：

- 四节点 uploaded state / success 均合计 9,107,746 行。
- 输入共 702,847 个唯一 post，跨节点重复为 0。
- 检测 CSV 共 1,405,694 条数据。
- 失败 JSONL 共 490 行，全部为 `image_routes`，非预期失败为 0。
- 四个完整归档共 441,470,532 字节。
- 本地四归档字节数和 SHA-256 均与远端 manifest 一致。
- 远端同一 SHA 归档均通过 `zstd -t`。
- 名单已另行使用 gzip 回收并解压，可在本机直接读取。
- 回收结束后复查 split2：四节点各一个生产进程，state 持续存在，
  非预期失败为 0，协调器仍按顺序运行。

