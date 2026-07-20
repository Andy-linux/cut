# Split2 HTTP 520 受控恢复记录

日期：2026-07-20

`split_2_multilingual_pornstars` 在 2026-07-20T09:38Z 至 09:42Z
出现一组源图下载 HTTP 520：

- node32：5 条 download
- node16：0 条非预期失败
- node8a：3 条 download
- node8b：5 条 download，另有 1 条由必需样本下载失败派生的
  sample_policy
- upload 失败：0

为防协调器把含下载失败的退出码 2 直接视为阶段安全完成，已暂停 node32
的协调器窗口，但未停止四个正在上传的 split2 进程。

恢复守护器：

- 脚本：`/opt/pornpics-cut-700w/bin/recover_split2_http520.sh`
- tmux：`cut:recover_split2_http520`
- 状态：`/opt/pornpics-cut-700w/state/split2_http520_retry.json`
- 日志：`/opt/pornpics-cut-700w/logs/split2_http520_retry.log`

恢复流程：

1. 等待当前 split2 四节点正常结束。
2. 保留并归档原 run metadata 和 exit code。
3. 仅重跑 node32、node8a、node8b，继续使用原 uploaded state 跳过成功项。
4. 检查补跑新增失败段不存在非 `image_routes` 失败。
5. 检查原 13 个 download 失败 identity 全部出现在补跑新增 success 段。
6. 仅当上述检查均通过时重新启动协调器并允许进入 split3；否则保持 blocked。

2026-07-20T10:39:47Z 快照：

- split2 state：4,543,008 / 5,509,014
- 四节点生产进程：各 1
- HTTP 520 数量：未继续增加
- 协调器：有意暂停
- 恢复守护器：单实例运行，`wait_current_run`

## 恢复完成

2026-07-20T11:28:47Z，受控恢复完成：

- split2 四节点 state 合计：5,509,014 / 5,509,014
- 原 13 个 HTTP 520 download identity：全部出现在补跑新增 success 段
- 补跑新增非预期失败：0
- 缺失目标 success：0
- node32、node8a、node8b 补跑审计：全部 `safe=true`
- node16 未补跑

审计通过后，恢复守护器重新启动单实例协调器。协调器重新确认 split1、
split2 已安全完成，并在 2026-07-20T11:28:48Z 按既定顺序启动
`split_3_remaining`。

2026-07-20T11:38:23Z 复查：

- 协调器：1 个实例
- split3 四节点生产进程：各 1 个
- split3 state：186,828 / 8,824,554
- split3 非预期失败：0
- node32 有 1 条缺实际 URL 的预期 `image_routes` 隔离
- 所有生产不变量及 completed manifest 行数/SHA 保持不变
