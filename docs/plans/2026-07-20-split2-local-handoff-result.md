# Split2 生产结果本地回收记录

日期：2026-07-20

`split_2_multilingual_media_items` 四节点结果已单独回收到：

`D:\workspace\cut-codex-r2-audit\output\split2_execution_handoff_20260720T1240Z`

该目录不包含 split1 文件。split1 仍位于独立目录：

`D:\workspace\cut-codex-r2-audit\output\split1_execution_handoff_20260720T0850Z`

回收内容包括完整 uploaded state、success、failed、crop、run log、run
metadata、exit code、输入检测 CSV、post_ids、分片 manifest，以及 HTTP
520 补跑的计划、目标、增量 success/failed 和最终审计。

验证结果：

- 四节点 uploaded state / success 均合计 5,509,014 行。
- 输入共 319,936 个唯一 post，跨节点重复为 0。
- 检测 CSV 共 639,872 条数据，每个 post 恰好 2 条。
- 四节点 post 并集与原始 split2 名单完全一致，缺失 0、额外 0。
- 累计 failed JSONL 共 132 行：
  - 118 行为预期 `image_routes` 隔离；
  - 13 行为已补跑成功的 HTTP 520 download 历史记录；
  - 1 行为同一下载故障派生的 `sample_policy` 历史记录。
- 13 个补跑目标全部出现在新增 success 集合。
- 补跑新增非预期失败为 0，缺失目标 success 为 0。
- 四个完整归档共 317,411,561 字节。
- 本地四归档字节数和 SHA-256 均与远端 manifest 一致。
- 远端同一归档均通过 `zstd -t` 和 tar 内容枚举。
- 名单包与审计包的本地 SHA-256 均与远端 checksum 一致。
- 名单与常用审计文件已经解压，可直接在 Windows 读取。
- node32 因跨洲单 TCP 吞吐退化，改用 8 个校验分片并行传输；逐分片
  SHA 和重组后整文件 SHA 均通过。

主索引：

- `output/split2_execution_handoff_20260720T1240Z/README.md`
- `output/split2_execution_handoff_20260720T1240Z/handoff_summary.json`
- `output/split2_execution_handoff_20260720T1240Z/split2_input_alignment.md`
