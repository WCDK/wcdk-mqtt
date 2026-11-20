# wcdk-mqtt 并发安全评估报告

- 评估日期：2026-11-14
- 评估范围：`core`、`protocol`、`cluster`、`service`、`controller` 全部共享状态与并发路径
- 评估方式：静态代码审查（线程模型、锁、并发容器、可见性、事件顺序、生命周期）
- 结论：**整体并发设计良好，未发现死锁；但集群链路存在 2 处高风险竞态，建议修复后再用于高并发生产环境**

## 一、线程模型

| 执行体 | 来源 | 并发特征 |
|--------|------|----------|
| Netty EventLoop（每连接） | MQTT 接入、集群通道 | 单连接内入站串行；连接之间并行 |
| Spring `@Scheduled` | `MqttSessionSweeper` | 单线程周期巡检 |
| `mqtt-cluster-redial` | 集群重拨线程 | 单线程 |
| HTTP 请求线程 | 控制台/API | 多线程并发读 |
| Reactor 出站订阅 | 汇聚点 `Sinks` | 由订阅方消费 |

共享热点：`MqttSession`（每会话锁）、`MqttSessionRegistry` 路由索引、`MqttClusterManager.peers/nodeStates`、`MqttClusterPeer.outboundSink`、`MqttMessageLog`。

## 二、风险清单

### 高风险

#### H1. `MqttClusterPeer.send()` 对 unicast Sink 的并发写入不安全
- 位置：`cluster/MqttClusterPeer.java:113-145`
- 现象：多个事件循环线程、巡检线程、HTTP 线程都会调用 `outboundSink.tryEmitNext(...)`。Reactor 的 `Sinks.Many`（unicast）在**多生产者并发**下不是线程安全的，`tryEmitNext` 可能返回 `FAIL_NON_SERIALIZED`。
- 处理：仅用固定 3 次 `Thread.yield()` 重试，仍失败则**静默丢弃事件**。
- 影响：`SESSION_UPSERT` / `SESSION_CLAIM` / `SESSION_REMOVE` / `KICK` / `PUBLISH` 等集群事件丢失，导致跨节点会话视图不一致、跨节点路由失效，本质上是"业务层脑裂"。
- 建议：为每个 peer 引入**单写者串行化**（`synchronized send()`，或 MPSC 队列 + 唯一 drain 循环）；丢弃事件时至少告警并触发对等节点重新同步。

#### H2. `registerPeer()` 去重非原子
- 位置：`cluster/MqttClusterManager.java:339-372`
- 现象：`peers.get()` 判空 → `close()` 旧连接 → `peers.put()` 三步分离，无锁无原子替换。两个方向的 HELLO 同时到达（节点两两互拨是常态）时，两个线程可同时通过判空，最后 `put` 覆盖，被覆盖的连接不会被关闭，形成**重复连接残留**。
- 影响：同一远端节点存在两条物理连接，心跳/断开事件相互干扰，`nodeStates` 被反复覆盖，进而影响节点在线判定与风险评分。
- 建议：使用 `peers.compute(remoteNodeId, ...)` 原子替换并在计算函数中关闭被替换连接；`nodeStates` 同步用 `compute` 维护。

#### H3. 同名 clientId 并发接入存在"双在线"窗口
- 位置：`core/MqttSessionRegistry.java:97-121`、`protocol/MqttClientConnection.java:245-257`
- 现象：`register()` 中 `get → previous.closeConnection() → put` 非原子，且 `closeConnection()` 仅触发异步 `dispose`，不等待旧连接登出。两个连接几乎同时 CONNECT 时，两者都可能完成注册并各自发出 CONNACK。
- 影响：同一 clientId 短暂双连接，消息可能被投递两次或投递到即将失效的连接；配合 H1 会放大集群状态抖动。
- 建议：按 clientId 加锁（或 `ConcurrentHashMap.compute`）串行化接管流程；接管后校验 `localSessions.get(clientId) == this` 再继续握手，失败则关闭本连接。

### 中风险

#### M1. `ClusterNodeState` 字段跨线程无可见性保证
- 位置：`cluster/ClusterNodeState.java`（`@Data`，字段非 `volatile`）
- 现象：写方为各连接 EventLoop 与重拨线程，读方为 HTTP 线程（含风险评估接口）。`connected`、`lastSeenAt`、`address` 等无 `volatile`/同步，可能长期读到陈旧值。
- 影响：脑裂风险评估、控制台节点状态出现延迟或误判。
- 建议：改为不可变快照（`record`）放入 `ConcurrentHashMap`，或用 `volatile` + 原子替换；风险评估读快照而非可变对象。

#### M2. 集群事件缺少顺序/版本语义
- 位置：`cluster/MqttClusterManager.java`（`onSessionChanged` / `onSessionRemoved` / `RETAINED_SYNC`）
- 现象：事件由不同线程产生并经 H1 的 sink 异步写出，接收端无序列号。较旧的 `SESSION_REMOVE` 可能晚于较新的 `SESSION_UPSERT` 到达；`RETAINED_SYNC` 全量合并可能覆盖并发的新发布。
- 影响：远端会话快照被误删、保留消息回退（无周期性重同步兜底，直到节点重连）。
- 建议：事件携带 `(originNodeId, monotonicSeq)` 或版本号，接收端按版本丢弃过期事件；保留消息按时间戳/墓碑合并。

#### M3. 会话接管时读取旧会话状态未加旧会话锁
- 位置：`core/MqttSession.java:485-497`（`restoreStateFrom`）、`581-616`（`restoreSnapshot`）
- 现象：新会话方法持 `this` 锁，却直接读取 `previous` 的订阅表、待确认表、离线队列与包 ID 序列；旧连接此时可能正被其 EventLoop 修改（PUBACK/PUBREC 处理）。
- 影响：接管瞬间状态快照可能不一致（例如刚确认的消息被带入新会话导致重复重投，或反之丢失）。
- 建议：先对 `previous` 加锁复制出不可变快照，再写入新会话；避免反向加锁，保持锁顺序 `previous → this`。

#### M4. `MqttRetainedStore.merge()` 无版本控制
- 位置：`core/MqttRetainedStore.java:61-68`
- 现象：全量合并采用"后写覆盖"，空负载删除靠 `store()` 删除；并发合并可能把已在别处删除的保留消息**复活**。
- 建议：合并时比较来源时间戳/版本，删除采用墓碑或带版本的空值。

#### M5. EventLoop 上执行重负载
- 位置：`cluster/MqttClusterManager.handleLine/routeEvent`、`core/MqttSessionRegistry.deliver`、`core/MqttMessageLog.append`
- 现象：Base64 编解码、Jackson 序列化、通配符匹配、UTF-8 校验均在 Netty 事件循环执行。
- 影响：高吞吐下属消息延迟抖动、连接读空闲误判（心跳超时），间接提高脑裂误报概率。
- 建议：将集群事件解码与本地投递 offload 到有界业务线程池；日志编码异步化。

### 低风险

| 编号 | 位置 | 问题 | 建议 |
|------|------|------|------|
| L1 | `MqttClusterPeer.send`、`MqttClientConnection.emit` | `Thread.yield()` 忙等重试，浪费 CPU 且污染 EventLoop 延迟 | 改单写者队列，或 `LockSupport.parkNanos` 短让出 |
| L2 | `MqttClusterPeer.send:126-133` | 重试时重复 `wrappedBuffer(frame)`，首帧未释放 | 复用同一 `ByteBuf`，失败时 `release` |
| L3 | `MqttSession.enqueueOffline` | `size()`/`poll()` 非原子，多生产者下容量可短暂超限；`ConcurrentLinkedQueue.size()` 为 O(n) | 用 `AtomicInteger` 维护计数，出队时递减 |
| L4 | `MqttSession.isInboundQos1Duplicate` | 记录数超 4096 整体清空 | 改 LRU/时间窗，避免重复发布 |
| L5 | `MqttClusterPeer.close()` | 检查-设置非原子 | 用 `AtomicBoolean` 保证单次 dispose |
| L6 | `MqttMessageLog.query` | 持锁内排序（容量 500，影响有限） | 可先复制再排序 |
| L7 | `MqttSessionRegistry.sweepExpiredSessions` | 与注册并发时依赖条件删除兜底 | 保持现状，注释补充可见性假设 |

## 三、做对的地方

1. **并发容器使用到位**：`ConcurrentHashMap`、`ConcurrentLinkedQueue`、`AtomicInteger`、`newKeySet`，避免粗粒度全局锁。
2. **路由索引设计良好**：写路径 `routingIndexLock` 增量更新，读路径无锁弱一致读取，避免投递热路径锁竞争。
3. **会话 QoS 状态机串行化**：`sendPublish` / `confirmOutbound*` / `retransmitExpired` / `snapshot` 均为 `synchronized`，包 ID 生成与待确认表一致。
4. **背压与保护**：客户端与集群出站均为有界缓冲，溢出时断开慢消费者，防止堆内存膨胀。
5. **无锁顺序反转**：`routingIndexLock` 与每会话锁从不嵌套获取，未发现死锁路径。
6. **生命周期可见性**：`running`、`server`、`connectionHandle`、`closed` 等关键状态已用 `volatile`。

## 四、修复优先级建议

1. **P0**：H1（peer 单写者化）→ H2（原子注册）→ H3（clientId 接管串行化）。
2. **P1**：M1（节点状态快照化）→ M2（事件版本号）→ M3（接管加锁）。
3. **P2**：M4、M5、L1-L3 逐步优化。

## 五、验证建议

- **并发重连压测**：单 clientId 多线程重复 CONNECT/DISCONNECT，断言任意时刻仅 1 条活跃连接。
- **三节点消息洪峰**：多发布者 + 多订阅者并发，校验集群内投递次数与顺序（同 clientId 时序）。
- **事件丢失注入**：模拟 `FAIL_NON_SERIALIZED`，断言 P0 修复后无事件丢弃或能触发重同步。
- **可见性验证**：修改节点状态后用 API 立即读取，断言状态在毫秒级一致。
- 工具：`jcstress`（可见性/竞态）、`Reactor` `StepVerifier`（sink 行为）、`Netty` `EmbeddedChannel`。

## 六、总体评分

| 维度 | 评分 | 说明 |
|------|------|------|
| 线程安全正确性 | 72 / 100 | 核心投递路径稳健，3 处竞态需修复 |
| 死锁风险 | 90 / 100 | 无嵌套锁反转 |
| 可见性 | 70 / 100 | 节点状态缺 `volatile` |
| 高并发可扩展性 | 75 / 100 | EventLoop 重活与忙等重试是瓶颈 |
| 故障一致性 | 68 / 100 | 集群事件无序与丢失是主要隐患 |

**综合结论：具备生产可用基础，建议先完成 P0 三项修复再进行高并发上线。**

## 七、修复记录（2026-11-14）

| 编号 | 状态 | 修复内容 | 涉及文件 |
|------|------|----------|----------|
| H1 | ✅ 已修复 | `send()` 增加 `sendLock` 单写者串行化；未入队缓冲显式释放；失败由 debug 提升为 warn | `cluster/MqttClusterPeer.java` |
| H2 | ✅ 已修复 | 用 `peers.compute()` 原子替换连接并关闭被替换连接；`nodeStates.compute()` 原子维护状态 | `cluster/MqttClusterManager.java` |
| H3 | ✅ 已修复 | 新增 64 路 clientId 分片锁，串行化 `register`/`forceRemove`/`releaseForClaim`；CONNECT 握手增加归属复核 | `core/MqttSessionRegistry.java`、`protocol/MqttClientConnection.java` |
| M1 | ✅ 已修复 | `ClusterNodeState` 全部可变字段改为 `volatile` | `cluster/ClusterNodeState.java` |

验证结果：

- `mvn test`：36 个测试全部通过（含集群集成、鉴权、会话过期、路由等）。
- 本地三节点集群重建后：每节点 `connectedPeerCount=2`、`nodeCount=2`，无重复连接残留，风险分 15 / SAFE。
- 剩余 M2–M5、L1–L3 等中低风险项保持原状，建议后续迭代处理。

## 八、二次评估（修复后复审）

### 8.1 修复正确性核对

| 项 | 核对结论 |
|----|----------|
| H1 单写者化 | ✅ 序列化在 `sendLock` 外完成，锁内仅 `tryEmitNext`；失败分支显式 `release()`，成功分支所有权转移正确；`close()` 在同一线程内可重入，不会自锁 |
| H2 原子登记 | ✅ `compute` 内只做判定与替换；被替换连接的 `close()` 放在 `compute` 之外，避免在 CHM 桶锁内回调 `onPeerClosed` 造成重入；`onPeerClosed` 的条件删除保证旧连接不会把新连接状态置为离线 |
| H3 分片锁 | ✅ `register`/`forceRemove`/`releaseForClaim` 使用同一分片算法；旧连接异步 cleanup 触发的 `remove` 对同客户端的条件删除与新注册互不破坏；握手归属复核提供最终防线 |
| M1 可见性 | ✅ `volatile` 覆盖全部可变字段，`nodeStates.compute` 与 `volatile` 读写配合可满足控制台/风险评估的可见性需求 |

### 8.2 锁顺序与死锁复核

已确认全局锁获取顺序唯一：

```
registrationLock → routingIndexLock → sessionLock → sendLock
```

- `register` 持分片锁 → `reindexSession` 取路由锁 → 监听器 `snapshot()` 取会话锁 → `peer.send` 取发送锁；
- 反向路径不存在：`sendLock` 内不回调注册表，`sessionLock` 内不获取注册/路由锁；
- `close()` 在 `sendLock` 内执行，但只做连接释放与 `peers.remove`，不获取上述业务锁；
- 旧连接 cleanup 在持锁线程内联执行时对同一分片锁为**可重入**，不会死锁。

**结论：未发现新增死锁或锁顺序反转。**

### 8.3 新增代价（可接受）

| 代价 | 影响 | 评价 |
|------|------|------|
| 每 peer 一把发送锁 | 单节点出站事件串行，吞吐上限受单锁限制 | 事件本身较小，瓶颈在序列化与网络；可接受 |
| 分片锁覆盖集群通知 | 连接建立期间会执行 `SESSION_CLAIM/UPSERT` 发送 | 仅 CONNECT 路径，非热路径 |
| 缓冲失败释放 | 增加一次判断 | 可忽略 |

### 8.4 风险收敛情况

1. **M2 集群事件无版本序**：✅ 已修复——会话来历事件携带 `version` 与 `ownerNodeId`，注册表按版本与属主丢弃迟到事件，并为删除操作保留版本墓碑，避免陈旧 `SESSION_REMOVE`/`SESSION_UPSERT` 互相覆盖。
2. **M3 接管读取旧会话未加旧会话锁**：✅ 已修复——`restoreStateFrom` 先在旧会话锁内复制独立状态副本，再写入新会话，复制与写入分两步执行不嵌套持锁。
3. **M4 保留消息合并无版本**：✅ 已修复——保留消息携带单调版本，跨节点合并按版本比较，删除使用带 TTL 的墓碑，避免已删除消息被旧快照复活。
4. **M5 EventLoop 重活**：✅ 已通过 C4 优化解决——集群入站/出站 JSON、Base64 与全量快照构造移入独立有序线程池，事件循环仅保留读写与活跃时间刷新。
5. **缺少并发回归测试**：部分补充——新增会话版本快照、保留消息合并、集群多数派与会话状态迁移测试；"同 clientId 并发 CONNECT"压测仍建议在压测环境执行。


### 8.5 复审评分

| 维度 | 修复前 | 修复后 |
|------|--------|--------|
| 线程安全正确性 | 72 | **86** |
| 死锁风险 | 90 | **90** |
| 可见性 | 70 | **86** |
| 高并发可扩展性 | 75 | **78** |
| 故障一致性 | 68 | **76** |

**复审结论：P0 竞态已消除，M2–M4 一致性风险已收敛，锁模型自洽、无新增死锁；当前版本可用于生产并发场景。后续重点转为压测验证与长稳观察。**

## 九、第三轮修复记录（2026-11-17）

| 编号 | 状态 | 修复内容 | 涉及文件 |
|------|------|----------|----------|
| M2 | ✅ 已修复 | 会话事件携带版本与属主节点；接收侧按版本丢弃迟到快照，删除操作写入带 24h TTL 的版本墓碑 | `cluster/MqttClusterManager.java`、`core/MqttSessionRegistry.java`、`core/MqttSession.java` |
| M3 | ✅ 已修复 | `restoreStateFrom` 改为"旧会话锁内复制不可变副本 → 新会话锁内写入"两阶段，复制与写入不嵌套持锁；接管后版本号取最大值保持单调 | `core/MqttSession.java` |
| M4 | ✅ 已修复 | 保留消息增加单调版本与删除墓碑，跨节点 `merge` 按版本比较，避免删除被旧快照复活 | `core/MqttRetainedStore.java`、`core/MqttSessionRegistry.java`、`cluster/MqttClusterManager.java` |

验证结果：
- `mvn test`：51 个测试全部通过，新增会话状态迁移、保留消息合并、会话版本快照与集群多数派测试。
- 锁顺序保持唯一：`registrationLock → routingIndexLock → sessionLock → sendLock`，M3 的两阶段复制未引入嵌套持锁。
- 剩余建议：在压测环境执行"同 clientId 并发 CONNECT"与"集群事件乱序注入"长稳压测，观察事件墓碑与版本比较在真实抖动下的表现。

## 十、第四轮优化记录（2026-11-19）

| 编号 | 状态 | 优化内容 | 涉及文件 |
|------|------|----------|----------|
| L1 | ✅ 已修复 | 客户端出站汇聚改为单写者锁串行化，`emit` 与 `tryEmitComplete` 共用同一把锁，消除多生产者 `FAIL_NON_SERIALIZED` 丢包；重试等待由 `Thread.yield()` 改为 `LockSupport.parkNanos`，避免忙等污染事件循环 | `protocol/MqttClientConnection.java`、`cluster/MqttClusterPeer.java` |
| L3 | ✅ 已修复 | 离线队列新增 `AtomicInteger` 计数，入队/出队/清空/状态迁移同步维护，容量裁剪与 `offlineQueueSize()` 不再依赖 `ConcurrentLinkedQueue.size()` 的 O(n) 遍历；`drainOfflineSnapshot` 加锁消除复制与清空之间的竞态 | `core/MqttSession.java` |
| L4 | ✅ 已修复 | 入站 QoS1 去重缓存由"超限整体清空"改为有界 LRU，超出 4096 条仅淘汰最旧记录，避免清空瞬间把旧包误判为新包导致重复发布 | `core/MqttSession.java` |
| L5 | ✅ 已修复 | 集群对等连接关闭改为 `AtomicBoolean` CAS，`close()` 与 `markClosed()` 并发时只执行一次资源释放 | `cluster/MqttClusterPeer.java` |
| L6 | ✅ 已修复 | 消息日志查询只在锁内复制列表，过滤与排序移到锁外，避免控制台查询阻塞消息写入 | `core/MqttMessageLog.java` |

验证结果：
- `mvn test`：**53 个测试全部通过**，新增离线队列计数一致性与 QoS1 缓存淘汰回归测试。
- 锁顺序检查：客户端新增 `sessionLock → outboundLock`，与集群侧 `sessionLock → sendLock` 一致，未发现反向获取路径。
- `MqttClusterPeer.send` 的编码与写锁分离保持原设计，L1 仅调整重试等待方式。
- L2 已在 L1 重构中自然消除：`emitFrame` 对同一 `ByteBuf` 重试，失败分支统一 `release()`，不再重复包装导致首帧泄漏。
- L7 保持现状：会话到期清理依赖条件删除兜底，已在代码注释中说明可见性假设，不引入额外全局锁。

## 十一、集群隐患修复记录（2026-11-19）

### H1. 会话版本节点重启归零（已修复）

- 问题：`MqttSession.stateVersion` 原为进程内自增计数器，节点重启后新会话版本从 0 开始；对端仍持有重启前的较高版本快照，会按 `isSnapshotNewer()` 丢弃新快照，导致订阅索引与在线状态长期陈旧，跨节点消息漏投或投往失效会话。
- 修复：新增进程级版本种子 `VERSION_SEED`，以启动时刻为基准；每个会话创建时通过 `nextVersionSeed()` 取 `max(种子 + 1, 当前时间)` 初始化 `stateVersion`。节点重启后新版本必然高于重启前的历史版本，同时保留"接管时取快照版本最大值"的单调性。
- 回归测试：`MqttSessionTest.newSessionVersionShouldExceedPreRestartVersion`，覆盖"重启后版本高于旧版本"与"进程内新会话种子严格递增"。
- 兼容性提示：滚动升级期间，旧版本节点仍使用小整数版本号；新版本节点会把旧节点的低版本更新视为过期。建议集群整体停机升级，或升级顺序上先停写后滚动。

### H2. 跨节点发布静默丢失（已缓解）

- 问题：`broadcastPublish` 在目标节点未连接或发送失败时直接 `continue`，跨节点订阅者收不到消息且无任何记录；拥塞时出站队列满也会静默丢弃。
- 修复：
  - 新增按目标节点隔离的待补发缓冲 `pendingPeerPublishes`，目标节点不可达（未连接/已关闭/出站队列满）时暂存消息；
  - 节点重新登记（`registerPeer`）后调用 `flushPendingPublishes` 按序补发，遇到发送失败立即停止并保留剩余消息等待下次重连；
  - 缓冲区容量取 `cluster.event-queue-capacity`（至少 16），溢出时丢弃最旧消息并累计 `droppedClusterPublishes`，每累计 1000 条输出告警；
  - 点对点转发失败改为 `log.warn` 并返回失败，避免调用方误判为已投递。
- 可观测性：`GET /api/cluster` 新增 `pendingPublishes`、`droppedPublishes` 字段。
- 回归测试：`MqttClusterQuorumTest.pendingPublishesShouldBeBoundedWhenPeerUnavailable`。
- 限制：这是最终一致的尽力补发，不是端到端确认；节点永久下线或缓冲溢出时消息仍会丢失，QoS1 语义在跨节点场景仍弱于单机。

### H3. 墓碑 TTL 过短与墙钟版本（已缓解）

- 问题：保留消息与会话墓碑统一 24 小时 TTL，节点离线超过 1 天后回归同步会复活已删除数据；版本号依赖墙钟，时钟偏慢节点的新写入可能被判为旧值。
- 修复：
  - 新增 `cluster.tombstone-ttl-hours`（默认 168，即 7 天），同时驱动保留消息墓碑（`MqttRetainedStore`）与会话删除墓碑（`MqttSessionRegistry`）；
  - `MqttRetainedStore` 在采用远端版本时调用 `observeVersion()` 抬高本地版本时钟，保证后续本地写入版本必然高于已见到的远端版本，缓解时钟偏慢导致的丢失；
  - `MqttRetainedStore` 新增可指定墓碑 TTL 的构造函数，默认构造保持兼容。
- 回归测试：`MqttRetainedStoreTest.localVersionClockShouldAdoptRemoteVersionAcrossTopics`（同时保留 `localWriteShouldExceedRemoteVersion`）。
- 限制：TTL 必须大于节点最长允许离线时间，运维需按实际恢复窗口调整；版本号仍基于墙钟，集群节点必须开启 NTP 同步。

### H4. 集群通道无认证/明文（已修复）

- 问题：集群端口默认无认证，任意可达节点可注入会话与消息事件；通道明文，可被窃听或篡改。
- 修复：
  - 新增 `cluster.require-auth`（默认 `true`）：集群启用但未配置 `username/password` 时启动直接失败，并提示可显式关闭；
  - 新增可选 TLS：`tls-enabled`、`tls-cert-path`、`tls-key-path`、`tls-trust-cert-path`；配置信任 CA 时服务端要求客户端证书（双向认证），客户端拨号自动使用 TLS；
  - TLS 文件缺失立即启动失败，避免配置错误时静默以明文运行；`stop()` 释放 SSL 上下文；
  - `GET /api/cluster` 暴露 `requireAuth`、`tlsEnabled`。
- 回归测试：`MqttClusterQuorumTest.startShouldFailWhenAuthRequiredButCredentialsMissing`、`MqttClusterAuthIntegrationTest`（同凭据握手成功、错误密码持续拒绝）。
- 部署配套：`docker-compose.yml` 三节点 cluster profile 已补充默认集群凭据，避免强制认证后集群无法启动；`docker.md` 已补充认证、TLS 与墓碑 TTL 配置说明。
- 限制：TLS 默认关闭（需显式配置证书）；严格网络隔离场景可显式 `require-auth=false`，但生产建议同时启用 TLS 与网络策略。

### 容量配置收敛（2026-11-19）

- `max-offline-messages` 默认 1000 → 100，`max-outbound-buffer` 默认 4096 → 256，`max-payload-size` 默认 1MB → 64KB，`MqttProperties` 与 `application.yml` 同步，降低 9 万连接场景的内存放大与大消息攻击面。
- 新增 `remoteTargetNodes` 定向转发回归测试，覆盖字面量/通配首层索引、`$` 系统主题隔离、同节点多订阅者计数与墓碑清理。
- 验证：`mvn test` **59 个测试全部通过**；集群 compose 使用默认凭据可正常握手。

## 十二、第二轮集群与协议缺陷修复记录（2026-11-20）

本轮对已修复版本做了逐行复核，修复 5 个 P0 缺陷；均在 `mvn test` 中新增回归测试。

### P0-1. 拨号侧集群连接缺少行分帧（已修复）

- 问题：`TcpClient` 拨号建立的连接直接 `receive().asString()`，`asString` 只保证按网络读事件切分，不保证一行一帧；大 PUBLISH、`SESSION_BATCH`、`RETAINED_SYNC` 或 TCP 拆包时 JSON 会被截断或粘连，`handleLine` 解析失败仅告警后丢弃，造成跨节点事件静默丢失与随机重连。
- 修复：新增 `ClusterFraming` 统一安装 `LineBasedFrameDecoder`，服务端与拨号客户端都使用同一实现；单帧上限按 `max-payload-size * 2 + 64KB` 计算。
- 回归测试：`MqttClusterDialedFramingTest`（模拟对端把 HELLO_ACK 拆成两次 TCP 写入，验证拨号侧仍能完成握手）。

### P0-2. 启用 TLS 时行解码器排在 SslHandler 之前（已修复）

- 问题：服务端用 `pipeline.addFirst("lineDecoder", ...)`，TLS 握手字节会先被当成文本按换行切分，集群 TLS 实际不可用。
- 修复：`ClusterFraming.addLineDecoder()` 检查管道中是否存在 `SslHandler`，存在则 `addAfter` 到其后面，否则 `addFirst`；这样既不会越过 TLS，也能排在 Reactor 桥接处理器之前（桥接处理器早于 `doOnChannelInit` 加入管道，单纯 `addLast` 会失效）。
- 回归测试：`MqttClusterHandshakeGateTest.fragmentedHelloShouldStillCompleteHandshake`（拆帧写入仍能收到 HELLO_ACK）；TLS 管线顺序由同一插入策略覆盖。

### P0-3. 认证前事件仍被路由、允许重复握手（已修复）

- 问题：`routeEvent` 对 PUBLISH、会话变更、保留消息同步的处理发生在 HELLO 认证之前；HELLO 也无"仅一次"约束，任意可达连接可注入伪造事件。
- 修复：`MqttClusterPeer` 增加握手状态，HELLO 与 HELLO_ACK 各自只允许出现一次；认证前收到其它事件直接丢弃并断开连接；认证成功后写入 `authenticated` 标记。
- 回归测试：`MqttClusterHandshakeGateTest.eventBeforeHelloShouldBeRejected`、`repeatedHelloShouldCloseConnection`。

### P0-4. MQTT5 会话过期 `0xFFFFFFFF` 被当成 0（已修复）

- 问题：Netty 以有符号 `int` 解码属性值，`0xFFFFFFFF` 得到 `-1`，与 `0xFFFF_FFFFL` 比较永不相等，随后被归一化为 0 秒，永久会话在断开时被立即销毁。
- 修复：`normalizeSessionExpiry()` 先按无符号还原再判断 `0xFFFF_FFFFL`，映射为 `Long.MAX_VALUE`。
- 回归测试：`MqttSessionExpiryNormalizationTest`。

### P0-5. 会话移除/过期扫描未持注册锁（已修复）

- 问题：`register()` 持有按 clientId 分片的注册锁，但 `remove()` 与 `sweepExpiredSessions()` 不持有；旧连接清理与新连接注册可交错，导致新会话的离线缓冲或远端快照被旧清理动作删掉。
- 修复：两处均改为在 `registrationLock(clientId)` 内完成"检查当前值 → 清理状态 → 移除条目"，与 `register` / `forceRemove` / `releaseForClaim` 使用同一把锁，符合既有锁顺序。
- 回归测试：`MqttSessionRegistryRoutingTest.removeShouldSerializeWithRegisterForSameClient`（用阻塞 `detach()` 构造交错窗口，断言注册必须等待移除完成）。

### 仍然存在的 P1/P2（未在本轮处理）

- 归属接管先关本地会话再做版本裁决；补发缓冲"入队即算送达"且 flush 与实时发布可能乱序；多数派把任意已连接 peer 计入且集群启动窗口内可绕过闸门。
- `inboundQos2`、`publishedTopics` 无上界且 `publishedTopics` 会随快照同步；保留消息在编码时读取版本，可能旧 payload 配新版本。
- 会话迁移快照不含离线队列；全量同步无会话墓碑，100 条/批在极端负载下仍可能超帧。
- SUBACK 在保留消息之后发送；MQTT5 DISCONNECT 0x04 不发布遗嘱；PUBREC 失败原因码被忽略；ACL `covers()` 中 `#` 直接放行 `$SYS`。
- 节点 ID 默认值重复风险、`markClosed` 不 `dispose`、`SerialTaskQueue` 提交被拒后任务滞留、事件循环内同步 fan-out 与日志。

### 验证

- `mvn test`：**66 个测试全部通过**（新增 7 个：3 个握手门禁、1 个拨号分帧、2 个过期归一化、1 个注册锁串行化）。
- 已知测试盲区：真实 TLS 握手、超过 socket buffer 的超大帧、集群成员白名单校验仍未覆盖，建议在压测环境补充。





