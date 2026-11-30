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
租户权限系统不在首版范围。

## 有限租约的主写者路由

网络分区时，仅在发现里宣告 write 并不代表可以把写入发往任意集群。
`api_route/write_leases.py` 在统一整数逻辑时钟上记录本地可信签发者的
半开承诺窗 `[start,end)`，并把授权建立在真实承诺的仲裁交集上：

- 每个资源一份不可变授权合同，列出允许仲裁集合，任意两集合必须相交；
- 同一签发者对同一资源不得向不同主写者承诺重叠窗，重叠的新承诺在写入前
  整体拒绝，原承诺与下游可写区间不发生半更新；同一主写者的重叠窗可合并；
- 主写者在时刻 t 合法，当且仅当某个完整允许仲裁的每个成员都在 t 承诺它，
  因此证书只覆盖承诺窗的交集，两张票的最大到期时间不能拼出更长授权；
- 多资源写要求同一主写者在同一时刻为每个资源各持完整仲裁，区间取交集，
  不同资源的承诺不能凑票，也不能把两个不同时刻成立的证书拼成同一时刻；
- 查询返回全部最大合法时间段与分段见证（仲裁可随时间切换，见
  `segments`），不把许可压缩成单个最大 epoch 或最大 expires；
- `DiscoveryBook.negotiate_write` 绑定冻结发现版本、操作能力、正文摘要、
  请求窗与真实签发记录；缺失承诺只是 `pending-lease`，不会被伪造成
  API 不支持；
- `RouteBook.apply_write` 在执行时重核时钟与真实承诺，再向目标集群事件表
  整组追加一次写入并返回回执；协商令牌本身不是授权，缓存窗口不能越界执行；
- 相同写身份重放取原效果（回执可晚到），身份绑定（主写者/资源/正文/应用
  时刻）任何变化都拒绝；两位主写者的写各自按真实应用时刻核资格。

旧的单操作能力协商 `negotiate` 与 `route/prove` 保持兼容，只有新合同走
租约约束。范围限定四签发者、三允许仲裁、两个资源、两位主写者、时钟 0..10；
不模拟真实分布式共识、网络签名或副本同步，事件表只代表被授权的写操作本身。

```bash
python3 -m unittest tests.test_write_leases -v
```

后续可加入字段级协商、离线缓存租约、权限过滤、成本路由、预览隔离、
签名证明和版本迁移审计。
