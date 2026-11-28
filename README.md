# message-broker-listener-address-reconciliation-validator

校验 broker 的 **bind listener**（真实 socket 绑定地址）与 **advertised listener**
（写进 metadata 返回给客户端的地址）在迁移过程中的一致性，并计算客户端
**实际可达地址**的纯本地模拟器。

## 重要说明：不连接任何 broker

本工具**不发起任何网络连接**：不连接 broker、不执行真实 DNS 查询、不监听端口。
所有 bind、advertised、DNS 记录、TTL、broker 重启和客户端连接都由调用方以
数据形式输入，在内存中用模拟时钟（毫秒）推演。它回答的是“按这份配置与时间线，
客户端会连到哪里、哪里不可达、应该按什么顺序修复”，而不是对线上系统做探测。

运行环境：Node.js 24.16.0（`engines` 要求 `>=24`），零第三方依赖，仅使用
Node 内置模块与内置测试运行器（`node --test`）。

## 要解决的问题

典型故障：broker 迁移后 advertised listener 与真实 bind listener 不一致，
权威 DNS 已切换但客户端解析器缓存仍按旧 TTL 返回旧地址。客户端能连上
bootstrap broker，但 broker 返回的 metadata 又把客户端引导到另一个不可达地址。

模拟器把链路拆成可独立判定的几层：

- **bind 层**：listener 真实绑定的 `host:port`，支持 `0.0.0.0` / `::` 通配、
  IPv4-mapped 双栈语义和 internal/external scope 隔离。
- **advertised 层**：metadata 中广播的逻辑地址，可与 bind 不同。
- **DNS 层**：权威记录按模拟时间发布版本；客户端 `DnsCache` 按 TTL 缓存，
  TTL 未到期时持续拿到旧 IP，并显式标记 `DNS_STALE`。
- **metadata 层**：客户端按 `metadataMaxAgeMs` 缓存 metadata；broker 重启
  递增 epoch，过期后重新拉取，未过期则可能使用指向旧地址的 `METADATA_STALE` 快照。
- **客户端层**：按可达 scope（internal/external）与双栈偏好（v4/v6/any）
  选择地址，逐个与 broker 的 active bind 对账。

## 目录结构

- `src/endpoint.js`：endpoint 解析、IPv4/IPv6/DNS 分类、通配 bind 匹配规则。
- `src/dns.js`：`DnsRegistry`（权威记录与版本）与 `DnsCache`（TTL 缓存）。
- `src/broker.js`：`Broker` / `Listener` 状态机，迁移、pending 配置、重启、
  epoch 与 bind 冲突/复用检测。
- `src/client.js`：`Client` 连接模拟、bootstrap、metadata 缓存与全部错误码。
- `src/repair.js`：把错误码归并为有序修复计划。
- `src/scenario.js`：按时间线编排事件并汇总报告。
- `src/demo.js`：内置演示场景（含 DNS 过期、pending 重启、不可达客户端）。
- `src/cli.js`：命令行入口，输出 JSON 报告。
- `test/`：`node --test` 测试，覆盖 listener 迁移、metadata 过期、双栈、地址复用。

## 使用方式

运行内置演示场景：

```bash
node src/cli.js
```

读取自定义场景（文件参数或 stdin，内容为 JSON）：

```bash
node src/cli.js path/to/scenario.json
cat path/to/scenario.json | node src/cli.js
```

运行测试：

```bash
node --test
# 或
npm test
```

## 场景输入格式

```json
{
  "brokers": [
    {
      "id": "broker-1",
      "listeners": [
        {
          "id": "ext",
          "scope": "external",
          "bind": "10.0.0.10:9092",
          "advertised": "kafka.example.com:9092"
        },
        {
          "id": "mgmt",
          "scope": "external",
          "reusable": true,
          "bootstrapOnly": true,
          "bind": "10.0.0.1:9100",
          "advertised": "mgmt.example.com:9100"
        }
      ]
    }
  ],
  "dns": [
    { "host": "kafka.example.com", "atMs": 0,
      "records": [{ "ip": "10.0.0.10", "ttlMs": 120000 }] }
  ],
  "clients": [
    {
      "id": "app",
      "scopes": ["external"],
      "bootstrap": ["mgmt.example.com:9100"],
      "ipPreference": "v4",
      "metadataMaxAgeMs": 5000
    }
  ],
  "events": [
    { "type": "dns_publish", "atMs": 9000, "host": "kafka.example.com",
      "records": [{ "ip": "10.0.0.20", "ttlMs": 10000 }] },
    { "type": "listener_migration", "atMs": 10000, "brokerId": "broker-1",
      "restartRequired": false,
      "changes": [{ "listenerId": "ext", "bind": "10.0.0.20:9094",
        "advertised": "kafka-new.example.com:9094" }] },
    { "type": "broker_restart", "atMs": 30000, "brokerId": "broker-1" },
    { "type": "client_attempt", "atMs": 32000, "clientId": "app" }
  ]
}
```

事件按 `atMs` 排序执行；同一时刻固定按 `dns_publish → listener_migration →
broker_restart → client_attempt` 顺序处理。未在事件里显式 `client_attempt`
的客户端，会在时间线末尾自动评估一次。

### listener 字段

- `bind`：真实绑定地址，IPv6 写成 `[::]:9092`；`0.0.0.0` 仅接收 IPv4，
  `::` 默认接收 IPv6 与 IPv4-mapped 连接。
- `advertised`：metadata 广播地址，可以是 DNS 名称。
- `scope`：`internal` 或 `external`，客户端只能使用自身可达 scope 的条目。
- `reusable`：多个 listener 复用同一 bind 时必须显式声明；同 scope 同 bind
  无论是否 reusable 都视为冲突。
- `bootstrapOnly`：接受 bootstrap 连接，但不出现在 metadata 中。

### 事件类型

- `dns_publish`：发布某主机在 `atMs` 生效的新记录版本（模拟 DNS 迁移切换）。
- `listener_migration`：修改 listener 的 bind/advertised/active；
  `restartRequired: true` 时写入 pending，等 `broker_restart` 才生效。
- `broker_restart`：应用所有 pending 配置并递增 epoch，旧 metadata 缓存随之过期。
- `client_attempt`：客户端在该时刻执行一次完整连接尝试。

## 报告输出

`runScenario` 与 CLI 返回的 JSON 包含：

- `timeline`：每个事件的处理结果与每次客户端尝试是否可达、错误码。
- `finalMetadata` / `finalBinds`：场景结束时各 broker 的 metadata 快照与 bind 描述。
- `clients`：每个客户端最后一次尝试的实际可达地址（`effectiveReachable`，
  同时给出 advertised 逻辑地址与解析后的 socket 地址）和不可达 advertised。
- `unreachableClients`：最终仍不可达的客户端 id 列表。
- `errorAddresses`：扁平化的错误地址清单，含阶段、错误码、逻辑地址、
  实际 socket、scope 与过期 IP。
- `repairPlan`：有序修复步骤，见下。

### 错误码

- `DNS_NXDOMAIN`：权威 DNS 无该主机名。
- `DNS_FAMILY_MISMATCH`：记录地址族与客户端 v4/v6 偏好不匹配。
- `DNS_STALE`：权威记录已切换，但客户端缓存 TTL 未到期仍持有旧 IP。
- `BIND_NOT_FOUND`：解析出的 socket 没有匹配的 active listener。
- `BIND_AMBIGUOUS`：同一地址被多个同 scope listener 接收，去向不确定。
- `SCOPE_MISMATCH`：metadata 中没有客户端可达 scope 的 listener。
- `METADATA_STALE`：缓存的 metadata 快照指向已失效的旧 advertised 地址。
- `ADVERTISED_UNREACHABLE`：当前 metadata 中 advertised 地址全部不可达。
- `BOOTSTRAP_UNREACHABLE`：所有 bootstrap 地址均失败，无法拉取 metadata。
- `RESTART_PENDING`：listener 迁移配置已写入但 broker 尚未重启生效。

### 修复顺序

`repairPlan` 按“先恢复监听面，再修正控制面，最后处理缓存与客户端网络”排序：

1. `fix-bind`：恢复/修正 broker bind listener。
2. `restart-broker`：重启 broker 使 pending 配置生效。
3. `disambiguate-bind`：消除同地址多 listener 接收歧义。
4. `fix-advertised`：修正 advertised 与 metadata 广播地址。
5. `fix-dns`：更新权威 DNS 记录，迁移期降低 TTL。
6. `flush-dns-cache`：等待 TTL 过期或主动 flush 客户端/解析器缓存。
7. `align-client-network`：对齐客户端 scope 与双栈能力。

## 测试覆盖

- `test/listener-migration.test.js`：立即迁移、pending+重启、DNS TTL 过期恢复。
- `test/metadata-expiry.test.js`：metadata 缓存过期、epoch 递增、重启后刷新。
- `test/dual-stack.test.js`：IPv4/IPv6 双栈、通配 bind、v6 优先与回退、scope 隔离。
- `test/address-reuse.test.js`：internal/external 地址复用、冲突检测、NXDOMAIN
  与 bind 缺失的错误码区分。
