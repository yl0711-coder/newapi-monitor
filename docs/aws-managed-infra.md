# 主机监控交接与 Fargate 日志采集

本版本起，实例指标与站点探测由 Lightsail / CloudWatch 承接。Monitor 不再负责资源发现、主机上报、探活和证书告警，旧的 MONITOR_INFRA_* 配置不再生效。已有监控表仅保留结构和历史行，不执行清表、压缩或回填。

- 发版前检查每台目标主机的原生告警、内存/磁盘新样本、站点可用性/延迟与证书，以及通知订阅。旧平台特有的源站锁等规则不能直接视为已迁移。
- 发版后验收登录、同步状态、ECS 动态日志详情（启用时）、业务容量与排障功能。原 ECS 日志状态接口移到管理员只读路径 `/sync/ecs-log-sources`。保留 ECS 发现权限、CloudWatch Logs 排障和所有日志采集器。
- 新版验证通过后，再逐台核对旧主机采集器的所有权与健康检查依赖，更新对应检查清单，停用旧 hostagent。不要移除拒绝请求、Nginx、ECS 日志采集器或新主机指标上报服务，也不要撤销共用的采集凭据。
- 回退按运维手册恢复原镜像与配套数据。如需恢复旧监控，使用原版本的部署定义和固定镜像，核对采样后再决定是否切换通知。


## Fargate 内部日志采集避免 404

`monitor.nexusapi.link` 的 `/internal/*` 先由 Caddy 做来源网络限制，再由 Monitor 校验 Bearer Token。Fargate 若把该域名解析到公网，会以任务临时公网 IP 到达 Caddy，因不在白名单而得到刻意返回的 404。任务公网 IP 会随滚动部署变化，禁止把它逐个加入白名单。

生产建议：

1. 在 ECS 所在 VPC 创建私有 DNS 记录，让 `monitor.nexusapi.link` 解析到 Monitor Lightsail 私网地址。
2. 确认 VPC 到 Lightsail 的 `172.26.0.0/16` 对等路由为 active。
3. Caddy `/internal/*` 来源允许列表增加 ECS VPC CIDR `172.31.0.0/16`；Monitor 的 Bearer Token 鉴权继续保留。
4. 从一条新 Fargate 任务验证 `/internal/nginx`、`/internal/nginx-errors`、`/internal/nginx-evidence/v1`、`/internal/rejections` 均返回 200，再滚动替换其余任务。
5. 验证 Caddy 日志里的 `remote_ip` 是 `172.31.x.x` 而非任务公网 IP，并确认错误批次水位连续推进。

这个方案不向公网开放内部接口，也不依赖易变的 Fargate 公网 IP。
