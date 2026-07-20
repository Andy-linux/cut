# Split3 源域名故障受控恢复记录

日期：2026-07-20

## 异常

`split_3_remaining` 从 2026-07-20T14:16:40Z 起在四节点同时出现
源图下载 `HTTPS ReadTimeout`。异常集中于同一源域名：

`gallery-bondage-bukkake-lesbian-shemale.example-media.test`

2026-07-20T14:31:26Z 快照：

- split3 state：4,796,260 / 8,824,554
- download 历史失败：155
- 派生 sample_policy：10
- 预期 image_routes 隔离：53
- upload/crop/post/凭据失败：0
- 四节点生产进程：各 1

对四节点最近各 5 个失败对象做不输出 URL 的定向 GET 探测，20/20
均快速返回相同的 HTTP 404 页面。该结果表明源域名当前发生域级
可用性变化，不应把这些失败视为安全完成。

## 已采取措施

- 暂停 node32 的单实例协调器，防止 split3 带未解决下载失败完成。
- 保留四节点当前 worker，继续处理其他仍可用来源。
- 未修改输入名单、逐图路由、桶、key、裁切配置或 completed manifest。
- 未删除、截断或重建任何 state/success/failed/crop 日志。
- 部署 `recover_split3_source_outage.sh`，运行于
  `cut:recover_split3_source_outage`。

恢复守护器状态与日志：

- `/opt/gallery-cut-700w/state/split3_source_outage_retry.json`
- `/opt/gallery-cut-700w/logs/split3_source_outage_retry.log`

## 恢复门槛

守护器执行以下顺序：

1. 等待当前 split3 四节点结束，接受进程退出码仅限 0/2。
2. 对每节点最近 3 个失败对象做 Range 探测。
3. 四节点均连续两轮返回 HTTP 200/206 后才准备补跑。
4. 归档原 metadata/exit，保留现有 state，从 state 跳过成功项。
5. 四节点补跑后检查：
   - 补跑新增失败只能是预期 `image_routes`；
   - 原 download 失败 identity 必须全部出现在新增 success 集合。
6. 仅当四节点审计全部安全时恢复协调器；否则保持阻塞。

该流程不会自动更改路由。若源对象持续 404，任务将保持现场并等待
源恢复或用户决定是否更新路由。

## 探测解析修正

最初的生产失败是真实的源端下载异常：四节点共隔离 163 条
`ReadTimeout` 和 1 条 HTTP 520。源端恢复后，恢复守护器仍持续报告
HTTP 404，原因是日志解析保留了
`下载失败: <url>, 错误: ...` 中 URL 后的逗号，实际探测成了
`<url>,`。

守护器现会清除提取 URL 末尾的空格和逗号。部署前只读验证结果：

- 带尾逗号的守护器 URL 返回 HTTP 404；
- 去掉尾逗号的同一 URL 返回 HTTP 206；
- 四节点全部 164 个隔离下载 URL 均返回 HTTP 206。

该修正只影响恢复健康探测，不改变输入路由、completed manifest、
uploaded state、裁切规则、对象 key 或 R2 配置。
