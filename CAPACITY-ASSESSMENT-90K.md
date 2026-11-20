# wcdk-mqtt 9 万设备容量评估

- 评估日期：2026-11-14
- 目标规模：90,000 台 MQTT 设备
- 评估对象：当前代码 + 3 节点对等集群
- 结论速览：**可行，但有前提**。3 节点（每节点 3 万连接）在 Linux 主机上、按本文参数调优后可承载；单机 Docker Desktop 三容器方案不可用于该规模。

## 一、结论矩阵

| 场景 | 消息率假设 | 结论 | 说明 |
|------|-----------|------|------|
| 90k 在线，低频遥测 | 1 条/设备/60s ≈ 1,500 msg/s | ✅ 可行 | 资源与带宽均有余量 |
| 90k 在线，中频遥测 | 1 条/设备/10s ≈ 9,000 msg/s | ⚠️ 需调优 | 集群带宽与事件循环 CPU 进入关注区 |
| 90k 在线，高频遥测 | 1 条/设备/1s ≈ 90,000 msg/s | ❌ 当前架构不可行 | 集群全量转发 + Base64 + 单连接单写者成为硬瓶颈 |
| 90k 连接突发重连 | 连接风暴 | ⚠️ 需限速 | 每连接 6 条集群同步事件，需抖动错峰 |

## 二、资源模型（每节点 3 万连接）

| 资源 | 估算 | 依据 |
|------|------|------|
| 单连接内存 | 12–20 KB | Netty 通道/管道 10–16 KB + 应用对象 1.5–3 KB |
| 3 万连接内存 | 0.4–0.6 GB | 不含离线队列与突发缓冲 |
| JVM 建议堆 | `-Xmx2g` | 预留 GC 与突发空间 |
| 直接内存 | `-XX:MaxDirectMemorySize=1g` | Netty 池化直连缓冲 |
| 文件描述符 | ≥ 40k/节点 | 3 万连接 + 集群 + 临时 |
| 事件循环 | 8 线程（8 核） | 每线程约 3,750 连接，epoll 无压力 |

## 三、集群流量模型（关键约束）

节点数 `N=3`，消息率 `R`，平均负载 `P`，集群携带 Base64 放大 1.33 倍、元数据约 200B：

```
集群总消息量 = (N-1) × R = 2R
每节点出向带宽 ≈ (N-1) × R × (1.33P + 200B)
```

| 消息率 R | P=512B 时每节点出向 | 评价 |
|----------|---------------------|------|
| 1,500/s | ~2.6 MB/s（全网） | 余量充足 |
| 9,000/s | ~16 MB/s | 1GbE 可承受，CPU 需关注 |
| 90,000/s | ~160 MB/s | 超过 1GbE，且单线程 JSON 编码不可行 |

**核心问题：当前实现把每条发布无条件转发给全部对等节点**，不判断远端是否有订阅者。因此集群流量随“发布量 × 节点数”线性增长，这是 9 万高频场景的第一瓶颈。

> 更新（2026-11-14）：C1 已落地，发布仅转发给“存在匹配远端订阅者”的节点。上表 `(N-1) × R` 的最坏模型变为“跨节点订阅命中率 × R”，跨节点订阅较少时集群流量可下降一个数量级；全量广播模型已不存在。

## 四、代码层面瓶颈（按影响排序）

| 编号 | 位置 | 规模影响 | 建议 |
|------|------|----------|------|
| C1 | `MqttClusterManager.broadcastPublish` | 无订阅也转发，N 倍放大 | ✅ 已实现：远端订阅索引 + 按主题定向转发 |
| C2 | `sendStateSync` 新节点全量同步 | 3 万会话一次性推送，可能触发心跳超时重连 | ✅ 已实现：100 条/批的 `SESSION_BATCH` |
| C3 | `onSessionChanged` 每连接 6 条事件 | 连接风暴下集群同步风暴 | ✅ 已实现：CLAIM+OFFLINE_CLEAR+UPSERT 合并为单事件 |
| C4 | 事件循环内 JSON/Base64 | 高频下 p99 抖动、心跳误判 | ✅ 已实现：入站/出站独立有序线程池，JSON/Base64 编解码移出事件循环 |
| C5 | `overview()` 遍历并复制全部订阅 | 控制台高频轮询时 CPU 高 | ✅ 已实现：概览统计按窗口缓存，订阅计数不再复制订阅表 |
| C6 | 离线队列默认 1000 条 | 9k 离线会话最坏 4.6GB | 降到 100 条 |
| C7 | 每连接出站缓冲默认 4096 | 慢消费者放大内存 | 降到 256 |
| C8 | `max-payload-size=1MB` | 大消息攻击面 | 按业务降到 8–64KB |
| C9 | `deliver` → `bufferForRemoteSessions` 遍历全部远端快照 | 每条 QoS>0 消息 O(远端快照数)，9 万规模下约 5 亿次匹配/秒 | ✅ 已实现（T2）：远端离线持久会话索引，按主题定向候选 |

## 五、必改配置

### 应用配置

```yaml
wcdk:
  mqtt:
    broker:
      max-payload-size: 65536        # 按遥测实际大小收紧
      max-outbound-buffer: 256       # 原默认 4096
      max-offline-messages: 100      # 原默认 1000
      sweep-interval-seconds: 10     # 原 5
      message-log-capacity: 500
    cluster:
      heartbeat-interval-millis: 5000
      node-timeout-millis: 15000
      reconnect-delay-millis: 3000
    console:
      overview-cache-millis: 1000   # 概览统计缓存窗口，0 表示实时计算
```

### JVM（每节点 3 万连接）

```bash
JAVA_OPTS="-Xms2g -Xmx2g -XX:MaxDirectMemorySize=1g \
  -XX:+UseG1GC -XX:MaxGCPauseMillis=200 \
  -Dio.netty.leakDetection.level=disabled \
  -Dreactor.netty.ioWorkerCount=8"
```

### 操作系统（Linux 主机）

```bash
fs.file-max = 2000000
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.ipv4.ip_local_port_range = 10000 65000
net.netfilter.nf_conntrack_max = 262144
# 进程级
ulimit -n 120000
```

## 六、部署拓扑建议

```
        ┌──────────── L4 负载均衡（TCP 1883）────────────┐
        │                 │                 │            │
   node-1 (30k)      node-2 (30k)      node-3 (30k)
   独立 Linux 主机    独立 Linux 主机    独立 Linux 主机
        └──── 集群通道 28883 两两互连 ────┘
```

要点：

1. **每节点一台独立主机**，`advertise-host` 填主机内网 IP，`peers` 填其他主机 IP:28883。
2. **不要用单机 3 容器 + Docker Desktop 承载 9 万连接**：WSL2 端口转发、NAT 与 fd 限制会先成为瓶颈，且无主机级高可用。
3. 客户端接入经 L4（如 HAProxy/NLB）分发，无需会话粘性（对等模型任意节点可服务）。
4. 设备重连必须加**随机抖动**（建议 10–60s），避免整点/重启后的连接风暴。
5. 每节点预留 20% 余量，即单节点规划 2.4–2.7 万，而非压满 3 万。

## 七、验收指标（每节点）

| 指标 | 目标 |
|------|------|
| 在线连接 | 30,000 |
| 稳态消息率 | ≤ 3,000 msg/s/节点 |
| 集群出向带宽 | < 60% 网卡 |
| GC 停顿 | p99 < 200ms |
| 连接建立速率 | ≤ 1,000/s（配合抖动） |
| 文件描述符使用 | < 70% 上限 |
| 堆占用 | < 70% `-Xmx` |
| 离线队列总占用 | < 200MB |

## 八、分阶段压测计划

1. **阶段 1（单节点）**：1 万连接、1 条/60s，观察 RSS、fd、GC、p99。目标内存 < 250MB。
2. **阶段 2（单节点）**：3 万连接 + 连接风暴 1k/s，验证注册分片锁与集群同步。
3. **阶段 3（三节点）**：9 万连接、1 条/60s，验证跨节点投递与集群带宽。
4. **阶段 4（三节点）**：消息率爬坡至 9k/s，找到每节点 CPU/带宽拐点。
5. **阶段 5（故障注入）**：滚动重启单节点，观察全量同步耗时与心跳是否超时。

## 九、最终判断

- **9 万“在线连接”**：3 节点 × 3 万，调优后可以支撑。
- **9 万“设备低频上报”**：可以支撑。
- **9 万设备每秒一条（9 万 msg/s）**：C1 已落地，集群不再全量广播；T2 落地后离线缓冲也不再扫描全部远端快照，瓶颈转移到 C4（编码 offload）与单节点事件循环处理能力；需按阶段 4 压测确认实际拐点。
- 当前本地三容器集群仅用于功能验证，不代表 9 万容量。

## 十、C1/C2/C3 调优完成记录（2026-11-14）

### 10.1 实现内容

| 编号 | 实现要点 | 主要文件 |
|------|----------|----------|
| C1 | `MqttSessionRegistry` 新增远端订阅索引（`remoteFilterNodeCounts` 按过滤器统计属主节点、`remoteLiteralFilters`/`remoteWildcardFilters` 首层索引、`remoteClientSubscriptions` 客户端级差集）；`broadcastPublish` 改为按 `remoteTargetNodes(topic)` 定向发送，无匹配订阅者时不转发 | `core/MqttSessionRegistry.java`、`cluster/MqttClusterManager.java` |
| C2 | 新增 `SESSION_BATCH` 事件；`sendStateSync` 将会话与保留消息均按 `STATE_SYNC_BATCH_SIZE=100` 分批下发 | `cluster/ClusterEventType.java`、`cluster/MqttClusterManager.java` |
| C3 | `onSessionChanged` 将 `SESSION_CLAIM` + `OFFLINE_CLEAR` + `SESSION_UPSERT` 合并为单条带 `claim=true` 的 `SESSION_UPSERT`；接收方先释放同名本地副本再登记快照，上线快照同时清理离线缓冲；保留旧 `SESSION_CLAIM` 处理兼容旧节点 | `cluster/MqttClusterManager.java` |

### 10.2 索引一致性与权衡

- 远端索引随 `putRemoteSnapshot` / `removeRemoteSnapshot` / 本地 `register` / `remove` / 会话过期清理同步维护，复用 `routingIndexLock`，锁顺序仍为 `registrationLock → routingIndexLock → sessionLock → sendLock`。
- 新增节点刚连接、快照尚未同步完成前，定向转发可能漏发，属**最终一致**权衡；快照同步后会恢复。
- `$` 系统主题不被首层 `+`/`#` 通配过滤器命中，与本地路由语义一致。

### 10.3 验证结果

| 项目 | 结果 |
|------|------|
| Maven 编译 | ✅ 通过 |
| 单元/集成测试 | ✅ 36/36 通过（含集群跨节点投递、会话迁移） |
| 三节点集群重建 | ✅ 镜像重建并以 `--profile cluster` 重启 |
| 节点互连 | ✅ 每节点 `peers=2`、`nodes=2`，风险分 15 / SAFE |
| C1 实测 | ✅ node2 订阅、node1 发布，跨节点收到（`C1-SMOKE-PASS`） |
| C2+C1 联测 | ✅ node1 留持久订阅后重启 node2，分批同步完成，node2 发布仍能定向投递到 node1（`C2-SMOKE-PASS`） |

### 10.4 效果预估

- **C1**：集群消息量从 `(N-1) × R` 降为 `跨节点订阅命中率 × R`，跨节点订阅稀疏时带宽下降接近一个数量级。
- **C2**：新节点加入时的帧数由“每会话一帧”降为 1/100，避免瞬时撑爆对端出站缓冲与心跳超时。
- **C3**：连接建立产生的集群事件由 3 条/对等节点降为 1 条，连接风暴下事件量降低约 2/3。

### 10.5 C6–C8 配置优化完成记录（2026-11-19）

| 编号 | 实现内容 | 涉及文件 |
|------|----------|----------|
| C6 | `max-offline-messages` 默认值由 1000 降为 100，`MqttProperties` 与 `application.yml` 同步调整 | `config/MqttProperties.java`、`application.yml` |
| C7 | `max-outbound-buffer` 默认值由 4096 降为 256，并在 `application.yml` 显式声明，慢消费者更早被断开 | `config/MqttProperties.java`、`application.yml` |
| C8 | `max-payload-size` 默认值由 1MB 降为 64KB，降低大消息攻击面与内存放大 | `config/MqttProperties.java`、`application.yml` |
| C1 回归 | 新增 `remoteTargetNodes` 单元测试：覆盖按主题定向、通配首层索引、`$` 系统主题隔离、同节点多订阅者计数与墓碑清理 | `test/core/MqttSessionRegistryRoutingTest.java` |

验证结果：

- `mvn test`：**59 个测试全部通过**（新增 2 个定向转发用例）。
- 集群 compose 已补默认集群凭据，避免 H4 强制认证后 `--profile cluster` 启动失败。
- 剩余建议：9 万规模分阶段压测与长稳观察仍需在独立压测环境执行，用于验证收紧后的缓冲与负载上限是否符合实际业务模型；如业务确实需要更大负载，可通过配置单独放宽 `max-payload-size`。

### 10.6 C4 调优完成记录（2026-11-14）

| 项目 | 实现内容 |
|------|----------|
| 出站编码 offload | `MqttClusterPeer` 增加连接级有序队列 `SerialTaskQueue`，JSON 序列化在 `mqtt-cluster-outbound` 线程池执行；负载构造（Base64）通过 `LazyPayloadSupplier` 延迟到编码线程，多个对等节点共享同一份结果 |
| 入站解码 offload | `wire()` 为每个对等连接建立有序入站队列，`objectMapper.readValue` 与后续 `routeEvent` 在 `mqtt-cluster-inbound` 线程池执行，事件循环只负责读取与刷新活跃时间 |
| 全量同步 offload | `sendStateSync` 提交到出站线程池执行，会话快照构造、保留消息 Base64 不再阻塞集群入站队列 |
| 顺序保证 | 每个连接一个 FIFO 队列，同一节点的事件严格按提交顺序处理；跨节点仍并行 |
| 背压策略 | 队列达到 `event-queue-capacity`（默认 4096）时断开该对等连接并触发重连全量同步，避免无界内存增长 |
| 可配置项 | `wcdk.mqtt.cluster.codec-threads`（0=按 CPU 自动 2–4）、`wcdk.mqtt.cluster.event-queue-capacity`（默认 4096） |

验证结果：

- `mvn test`：39/39 通过（新增 `SerialTaskQueueTest` 覆盖 FIFO、容量与关闭语义）。
- 三节点集群重建后每节点 `peers=2`、状态 SAFE，跨节点发布与会话同步正常。
- 管理界面接口与数据格式不变；`peer.send()` 的返回值语义由“已写出”调整为“已接受发送”，控制台踢下线/点对点发布仍以“已下发”展示。

仍存在的一致性权衡：初始全量同步与实时会话事件可能交错，远端可能短暂保存较旧快照；C1 远端索引在同步完成后恢复准确。彻底解决需要 M2 的事件版本序。

### 10.7 C5 调优完成记录（2026-11-16）

| 项目 | 实现内容 |
|------|----------|
| 统计缓存 | `MqttSessionRegistry.statistics()` 按 `wcdk.mqtt.console.overview-cache-millis`（默认 1000ms）缓存在线数、离线数与订阅总数；窗口内控制台高频轮询直接命中缓存，不再反复遍历全部会话 |
| 单飞计算 | 缓存失效时在 `statisticsLock` 内串行重算并二次校验，避免并发轮询同时触发全量扫描 |
| 零拷贝计数 | `MqttSession.subscriptionCount()` / `SessionSnapshot.subscriptionCount()` 只返回 `size()`，替代 `subscriptions()` / `getSubscriptions().size()`，不再为统计复制订阅表 |
| 远端快照 | 远端会话统计改用 `remoteSnapshots.entrySet()` 与 `localSessions.containsKey()` 判断，避免 `findByClientId` 重复查找 |
| 配置项 | `wcdk.mqtt.console.overview-cache-millis`，0 表示每次实时计算（兼容需要强一致统计的场景） |

验证结果：

- `mvn test`：41/41 通过（新增 2 个统计用例，覆盖本地/远端聚合与缓存窗口命中）。
- 效果：概览接口的遍历开销从“每次轮询 × 全部会话/订阅复制”降为“每个缓存窗口一次遍历 + O(1) 计数”，控制台高频轮询对投递热路径的影响基本消除。
- 权衡：概览数据最多滞后一个缓存窗口（默认 1 秒），不影响控制台展示语义；如需实时值可将 `overview-cache-millis` 设为 0。

## 十一、T2 离线缓冲索引完成记录（2026-11-20）

### 11.1 实现内容

| 项目 | 实现要点 | 涉及文件 |
|------|----------|----------|
| 离线会话索引 | 新增 `remoteOfflineFilterClients`（过滤器 → 客户端）、`remoteOfflineLiteralFilters`（首层字面量 → 过滤器）、`remoteOfflineWildcardFilters`（首层通配）、`remoteOfflineClientFilters`（客户端 → 过滤器差集）；仅登记 `persistsAfterDisconnect() && !isOnline()` 且属主节点有效的远端快照 | `core/MqttSessionRegistry.java` |
| 投递路径 | `bufferForRemoteSessions` 改为 `matchedRemoteOfflineFilters(topic)` → 候选客户端 → 校验快照状态与订阅；不再遍历 `remoteSnapshots` | 同上 |
| 索引同步 | `indexRemoteSnapshot` / `removeRemoteSnapshotIndex` 在同一 `routingIndexLock` 内增量维护离线索引，与定向转发索引独立；`$` 系统主题不被首层 `+`/`#` 命中 | 同上 |
| 缓冲上限 | `pendingOffline` 改为 `OfflineBuffer`，O(1) 维护条数，超限丢弃最旧消息；新增 `pendingOfflineCount(clientId)` / `pendingOfflineMessages(clientId)` | 同上 |

### 11.2 验证结果

- `mvn test`：**73/73 通过**（新增 `MqttSessionRegistryOfflineIndexTest` 7 个用例）。
- 扫描量断言：1 万个不同首层字面量的远端离线快照下，一条发布只读取 1 个快照的订阅表（修复前为 10001 次）。
- 覆盖：通配/多过滤器去重、在线→离线索引迁移、`$` 主题隔离、会话移除/迁入清理、容量裁剪、非持久会话不登记。

### 11.3 效果与权衡

- 单条发布的路由工作量由 O(远端快照总数) 降为 O(命中过滤器数 + 命中离线会话数)，9 万规模下理论从约 5 亿次匹配/秒降到与命中订阅数同阶。
- 索引按 `routingIndexLock` 串行增量维护，未新增锁层级，锁顺序仍为 `registrationLock → routingIndexLock → sessionLock → sendLock`。
- 快照尚未同步到本节点时仍然无法缓冲（既有最终一致权衡），由 T3 的快照携带离线队列 + T4 墓碑同步补齐。



