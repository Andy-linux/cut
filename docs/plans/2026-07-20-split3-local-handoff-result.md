# Split3 生产结果本地回收记录

日期：2026-07-20

`split_3_remaining` 四节点执行结果和输入名单已单独回收到：

`D:\workspace\cut-codex-r2-audit\output\split3_execution_handoff_20260720T1643Z`

该目录不包含 split1 或 split2 文件；已有两批仍保留在各自目录：

- split1：`output/split1_execution_handoff_20260720T0850Z`
- split2：`output/split2_execution_handoff_20260720T1240Z`

回收内容包括完整 uploaded state、success、failed、crop、run log、
run metadata、exit code、输入检测 CSV、post_ids、分片 manifest，以及
源站故障补跑的计划、目标、增量 success/failed 和四节点最终审计。

验证结果：

- 四节点 uploaded state / success 均合计 5,297,263 行。
- 旧 completed manifest 跳过 3,527,291 张；split3 可处理图片
  8,824,554 / 8,824,554 已全部覆盖。
- 输入共 509,917 个唯一 post，跨节点重复为 0。
- 检测 CSV 共 1,019,834 条数据，每个 post 恰好 2 条。
- 四节点 post 并集与检测 identity 并集均与原始 split3 完全一致：
  缺失 0、额外 0。
- 本次遵照既定范围，没有重新验证全局 27,606,303 个实际 R2 URL。
- 累计 failed JSONL 共 292 行：
  - 164 行 download 历史记录全部补跑成功；
  - 10 行 sample_policy 是同一下载故障的派生历史记录；
  - 118 行 image_routes 是 59 个预期隔离在两次运行中的追加记录。
- 补跑新增 success 共 302 行；164 个原失败 identity 全部成功。
- 四节点补跑审计均为 `safe=true`，新增非预期失败和缺失目标均为 0。
- 四个完整归档共 328,066,020 字节。
- 远端归档均通过 `zstd -t` 和 tar 内容枚举。
- 本地 22 个传输分片逐个通过 SHA-256；重组后四个完整归档的
  字节数和 SHA-256 均与远端 manifest 一致。
- 名单包与审计包的本地 SHA-256 均与远端 sidecar 一致。
- 名单和审计文件已经解压，可直接在 Windows 读取。

主索引：

- `output/split3_execution_handoff_20260720T1643Z/README.md`
- `output/split3_execution_handoff_20260720T1643Z/handoff_summary.json`
- `output/split3_execution_handoff_20260720T1643Z/split3_input_alignment.md`
