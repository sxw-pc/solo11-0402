# 跨集群 API 能力见证与操作路由台

离线 Python/SQLite 业务控制面。每个集群的 API 发现保留自己的修订与完整性；
客户端提出操作和有序版本需求，系统在候选集群中选择可证目标或延期。
执行回执核对路由令牌、服务端修订和实际业务授权，能力撤回触发重路由。

```bash
python -m pip install . --no-deps --no-build-isolation
python -m api_route sample --fixture examples/sample-normal.json --db sample.sqlite
python -m api_route route --fixture examples/route-normal.json --db route.sqlite
python -m api_route route --fixture examples/route-unknown.json --db unknown.sqlite
python -m api_route prove --fixture examples/proof-normal.json --db proof.sqlite
python -m api_route prove --fixture examples/proof-withdrawn.json --db withdrawn.sqlite
python -m unittest discover -s tests -v
```

所有示例为合成数据。`sample-partial.json` 的部分发现不能证明资源不存在；
`proof-withdrawn.json` 的旧令牌不可沿用。真实 Kubernetes API、网络路由和
租户权限系统不在首版范围。后续可加入写主租约、字段级协商、离线缓存租约、
权限过滤、成本路由、预览隔离、签名证明和版本迁移审计。

## 跨集群、有预算的资源清单

在一次逻辑查询中固定 `client`、`resource`、`namespace`、API 版本、集群集合和
总取页预算，先按每个集群的原生 `manifest` 规划，再按各自的原生上下文逐页取到
真实末页。只拿到 manifest 数量、某个集群声明 `list` 能力或一次
`server_supported=true` 都不算完成；空清单同样需要一张真实末页。

- 预算按原生取页身份计：每个新的合法 `fetch`（含 `expired`）花一单位，原身份
  重送只返回旧回执、不再扣费。同一查询内换修订、开新尝试或重启进程都不会重置
  已花额度。
- 修订选择按分量比较，不把不同集群的修订号相加；调用方给出集群顺序即可决定优先
  更新哪一边。返回预算内所有不可再逐集群提高的合法切面及各自取页安排。
- 可信迁移声明给出同一 UID 的删除端与加入端；切面必须同时包含两端或同时停在
  两端之前，禁止半笔迁移。
- 保留下限提升后，未取后缀返回 `expired` 并耗掉第三页，查询保持未完成并保留已见
  对象；不得把旧首页与新上下文尾页拼接。已完整交付的清单仍证明其精确修订，重试
  原查询原样返回，新查询才按当前修订与新预算重新选择。

