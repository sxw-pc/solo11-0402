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
