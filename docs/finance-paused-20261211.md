# 经营核算暂停与内部账号事实保留（2026-12-11）

经营核算将迁到后续的财务模块。在此之前，Monitor 停止经营核算报表和注册赠送事实采集。内部测试账号事实继续采集，渠道管理、渠道数据状态和内部账号配置照常工作。

## 开关

| 变量 | 暂停期建议值 | 说明 |
| --- | --- | --- |
| `MONITOR_FINANCE_ENABLED` | `false` | 关闭经营核算报表。导航隐藏「经营核算」，内部测试账号配置移到渠道管理页（同一接口、同一权限：管理员可查看，超级管理员可保存）。 |
| `MONITOR_FINANCE_FACTS_SYNC_ENABLED` | `true` | 事实采集总闸门。内部账号小时事实由它驱动，需保持开启。 |
| `MONITOR_FINANCE_GIFT_FACTS_SYNC_ENABLED` | `false`（新增，默认 false） | 全站消费、额度调整、注册赠送小时事实（赠送主账本）。关闭后不再读取来源库，数据同步页显示“注册赠送已暂停”，不再显示旧错误。开启前须同时开启上一项。 |
| `MONITOR_FINANCE_FACTS_READ_ISOLATION_ENABLED` | 保持现值 | 内部账号事实走独立只读连接，不排在事实写入后面。现在开启报表或事实采集其中一项即可使用。 |
| `MONITOR_FINANCE_FAST_SNAPSHOT_ENABLED`、`MONITOR_FINANCE_REPORT_SNAPSHOT_READ_ENABLED`、`MONITOR_FINANCE_REPORT_SNAPSHOT_SHADOW_ENABLED`、`MONITOR_FINANCE_CUR_ARTIFACT_ENABLED` | `false` | 只服务报表。快速快照和 CUR 产物需要 `FINANCE_ENABLED=true`，否则启动校验会失败，所以要和它一起关。 |
| `MONITOR_FINANCE_GIFT_HANDOFF_*`、`MONITOR_FINANCE_RECHARGE_MAINTENANCE_ENABLED` | 清空或设为 `false` | 赠送交接预检需要 `FINANCE_ENABLED=true`，否则启动校验失败。充值维护在报表关闭时只会不可用，不影响启动。 |

## 隔离

注册赠送通道失败（包括行数上限）只在本通道内退避，按 5、10、20、40、60 分钟逐次延长。它不再触发全体用量事实共用的来源退避，因此不会让内部账号通道或用户用量通道返回“查询槽位繁忙”，`/ready` 也不会因此出现 `facts_source_backoff`。已经生效的共用退避仍会拦住注册赠送通道。

## 数据保留

- 已有的经营核算表和赠送事实全部保留，不会被删除或清理。
- 只要开启了报表或事实采集，或者 `finance_user_hour_states` 中有数据，留存清理就不会删除 `MONITOR_FINANCE_START_DATE` 之后的小时聚合。
- 外部对账读取的 `channel_finance_versions`、`finance_internal_accounts`、`finance_channel_domain_periods` 以及域名、充值恢复相关表，写入方都不受这些开关影响。

## 回滚

只需改环境变量：把 `MONITOR_FINANCE_ENABLED` 和原来的快照开关恢复成原值，并设置 `MONITOR_FINANCE_GIFT_FACTS_SYNC_ENABLED=true`，即可恢复原行为。赠送通道会从保留的游标处继续。
