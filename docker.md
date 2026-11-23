# Docker 部署指南

`wcdk-mqtt` 是基于 Spring Boot + Reactor Netty 的响应式 MQTT Broker，所有状态（会话、保留消息、离线队列）保存在内存中，重启后重置，集群节点之间自动同步。

默认端口：

| 端口  | 用途                                       |
| ----- | ------------------------------------------ |
| 38082 | HTTP 管理接口与网页控制台                  |
| 1883  | MQTT 接入（MQTT 3.1 / 3.1.1 / 5.0）        |
| 28883 | 集群对等通道                                |

## 一、构建镜像

```bash
docker build -t wcdk1024/wcdk-mqtt:1.0.0 .
```

## 二、单节点部署

仓库自带 `.env`（`COMPOSE_PROFILES=single`），因此直接执行下面的命令即可启动单节点：

```bash
docker compose up -d
```

等价于显式指定 profile：

```bash
docker compose --profile single up -d
```

启动后访问：

- 网页控制台：`http://localhost:38082/`（默认账号 `admin/admin`）
- MQTT 接入：`localhost:1883`

查看日志与停止：

```bash
docker compose logs -f mqtt-broker
docker compose down
```

## 三、多节点集群部署

集群为**对等模型**，所有节点地位相同，不存在 MASTER/WORKER 之分：

- 每个节点都在自己的 `bind-port`（默认 28883）上监听；
- 每个节点按 `peers` 列表主动拨号其他节点，同时接受别人的拨号；
- 重复连接由两侧按「节点 ID 字典序较小的一方保留自己拨出的连接」自动消解；
- 会话、保留消息、消息发布在节点间实时同步。

启动内置的三节点集群：

```bash
docker compose --profile cluster up -d
```

三个节点映射到宿主机的端口：

| 节点     | 控制台 | MQTT  | 集群  |
| -------- | ------ | ----- | ----- |
| node-1   | 38082  | 1883  | 28883 |
| node-2   | 38083  | 1884  | 28884 |
| node-3   | 38084  | 1885  | 28885 |

验证集群连通：打开任一节点的控制台 → 「集群」页签，应看到另外两个节点状态为「在线」。

```bash
docker compose --profile cluster ps
docker compose --profile cluster logs -f mqtt-node1
```

## 四、集群关键配置

多节点部署必须正确配置以下三项（compose 已给出示例）：

| 环境变量                                  | 说明                                                     |
| ----------------------------------------- | -------------------------------------------------------- |
| `WCDK_MQTT_CLUSTER_ENABLED`               | 是否启用集群，单实例设为 `false`                         |
| `WCDK_MQTT_CLUSTER_NODE_ID`               | 节点唯一 ID，同一集群内不能重复                          |
| `WCDK_MQTT_CLUSTER_ADVERTISE_HOST`        | 本节点对外公布的地址，其他节点据此回连；容器网络填服务名 |
| `WCDK_MQTT_CLUSTER_PEERS_0`、`_1`、`_2`…  | 对等地址列表，格式 `host:port`，下标从 0 开始            |
| `WCDK_MQTT_CLUSTER_BIND_PORT`             | 集群监听端口，默认 28883                                 |
| `WCDK_MQTT_CLUSTER_HEARTBEAT_INTERVAL_MILLIS` | 心跳间隔，默认 5000ms                                |
| `WCDK_MQTT_CLUSTER_NODE_TIMEOUT_MILLIS`   | 节点判定超时断开的毫秒数，默认 15000ms                   |
| `WCDK_MQTT_CLUSTER_EXPECTED_NODES`        | 固定成员数（含本节点），三节点集群填 `3`；`0` 表示按 peers 数量 + 1 推导 |
| `WCDK_MQTT_CLUSTER_QUORUM_ENABLED`        | 是否启用多数派校验，默认 `true`                          |
| `WCDK_MQTT_CLUSTER_USERNAME` / `_PASSWORD` | 集群通道认证凭据，默认强制要求，所有节点必须一致          |
| `WCDK_MQTT_CLUSTER_REQUIRE_AUTH`          | 是否强制集群认证，默认 `true`；仅在集群端口已完全隔离时可关闭 |
| `WCDK_MQTT_CLUSTER_TLS_ENABLED`           | 是否启用集群通道 TLS，默认 `false`                       |
| `WCDK_MQTT_CLUSTER_TLS_CERT_PATH` / `_KEY_PATH` | 集群证书与私钥（PEM），启用 TLS 时必填             |
| `WCDK_MQTT_CLUSTER_TLS_TRUST_CERT_PATH`   | 互信 CA 证书，配置后启用双向认证                          |
| `WCDK_MQTT_CLUSTER_TOMBSTONE_TTL_HOURS`   | 删除墓碑保留小时数，默认 168，必须大于节点最长离线时间    |
| `WCDK_MQTT_CLUSTER_STATE_SYNC_BATCH_BYTES` | 全量同步单帧目标字节数，默认 524288；批次同时受 100 条与字节预算约束 |
| `WCDK_MQTT_CLUSTER_MAX_FRAME_BYTES`       | 集群单帧上限，默认 `0` 表示按负载上限与队列长度自动推算；手工设置时必须覆盖最坏单会话快照 |

> 全量同步的保留消息、会话快照与删除墓碑都按「最多 100 条或约 512 KiB」双阈值分批，Base64 编码后的实际长度计入预算。默认配置下（64 KiB 负载、100 条离线 + 128 条在途）帧上限自动推算为约 20 MiB，避免 13 条 64 KiB 保留消息（约 1.1 MiB）超过旧的 1 MiB 上限。

### 多数派与只读模式

集群按固定成员数计算多数派阈值：`quorum = expected-nodes / 2 + 1`。

- 达成多数派：正常接受连接与写入；
- 未达成多数派：本节点进入只读模式，拒绝新的 MQTT CONNECT，拒绝 QoS>0 与 retained 写入，QoS0 消息直接丢弃；
- 分区恢复后，保留消息与会话快照按版本对账，旧数据不会覆盖新数据，删除墓碑会同步传播。

三节点集群中任一节点离线仍有两票，可以继续写入；两个节点同时离线时剩余节点只读。
二节点集群的多数派阈值为 2，任一节点离线双方都无法写入，因此生产环境建议使用奇数个节点。

注意事项与配置校验：

1. `expected-nodes` 是分区裁决的唯一依据，不能依赖动态发现的节点数，否则孤立节点会误判自己仍是多数派。
2. 成员数为偶数时启动日志会给出告警，建议改用 1、3、5 等奇数成员。
3. 可用 `GET /api/cluster` 查看 `expectedNodes`、`quorumSize`、`reachableNodes`、`hasQuorum` 与 `readOnly`。

注意事项：

1. `advertise-host` 不能填 `0.0.0.0`，否则对等节点无法回连；跨宿主机部署时填宿主机 IP。
2. 节点间必须启用 NTP：保留消息与会话快照的版本号以时间为基准，偏差过大会影响新旧裁决。
3. 集群通道默认强制认证，启动前必须配置一致的 `username/password`，否则节点会快速失败退出。
4. TLS 默认关闭；跨不可信网络部署时请配置证书与私钥，并用 `tls-trust-cert-path` 启用双向认证。
5. 删除墓碑默认保留 7 天，节点离线时间不能超过该窗口，否则回归后可能复活已删除数据。

## 五、自定义对等拓扑

在宿主机上编写自己的 compose 文件，只依赖镜像即可：

```yaml
services:
  mqtt-a:
    image: wcdk1024/wcdk-mqtt:1.0.0
    ports:
      - "38082:38082"
      - "1883:1883"
      - "28883:28883"
    environment:
      WCDK_MQTT_CLUSTER_ENABLED: "true"
      WCDK_MQTT_CLUSTER_NODE_ID: node-a
      WCDK_MQTT_CLUSTER_ADVERTISE_HOST: 192.168.1.10
      WCDK_MQTT_CLUSTER_PEERS_0: 192.168.1.11:28883

  mqtt-b:
    image: wcdk1024/wcdk-mqtt:1.0.0
    ports:
      - "38083:38082"
      - "1884:1883"
      - "28884:28883"
    environment:
      WCDK_MQTT_CLUSTER_ENABLED: "true"
      WCDK_MQTT_CLUSTER_NODE_ID: node-b
      WCDK_MQTT_CLUSTER_BIND_PORT: 28883
      WCDK_MQTT_CLUSTER_ADVERTISE_HOST: 192.168.1.11
      WCDK_MQTT_CLUSTER_PEERS_0: 192.168.1.10:28883
```

> `bind-port` 是容器内监听端口，`ports` 映射决定宿主机端口；当两个节点跑在同一宿主机时，容器内端口保持一致、宿主机端口错开即可，`peers` 填的是**容器内端口**（同网络下）或宿主机映射端口（跨主机），以实际可达为准。

## 六、安全与持久化说明

- 控制台账号：`WCDK_MQTT_SECURITY_CONSOLE_USERNAME` / `WCDK_MQTT_SECURITY_CONSOLE_PASSWORD`，默认 `admin/admin`，生产环境务必修改。
- MQTT 认证：`WCDK_MQTT_SECURITY_USERNAME` / `WCDK_MQTT_SECURITY_PASSWORD`，并可用 `WCDK_MQTT_SECURITY_ANONYMOUS=false` 禁止匿名接入。
- 访问控制：通过 `wcdk.mqtt.acl.*` 配置主题级读写规则。
- **本地状态日志**：QoS>0 消息在确认前写盘，会话、保留消息与删除墓碑同步落盘，重启时回放恢复离线队列。默认目录为容器内 `./data/wcdk-mqtt`，务必挂载数据卷：

```yaml
    volumes:
      - mqtt-data:/data/wcdk-mqtt
volumes:
  mqtt-data:
```

  组提交窗口默认 2 ms，日志超过 64 MiB 后写全量快照并清空。完整配置项见 `application.yml` 的 `wcdk.mqtt.persistence`。

- **生产 profile**：`application-prod.yml` 配套启动自检。启用 `--spring.profiles.active=prod` 后，匿名接入、空凭据、默认控制台账号、ACL 关闭或默认放行、集群未认证都会直接拒绝启动；MQTT 与集群未启用 TLS 时给出中文告警。
- **接入端 TLS**：设置 `WCDK_MQTT_BROKER_TLS_ENABLED=true` 并挂载证书与私钥，Broker 在原有明文端口之外额外监听 `WCDK_MQTT_BROKER_TLS_PORT`（默认 8883）。明文端口保持兼容，生产环境建议由网络策略限制访问。
- **共享订阅**：支持 MQTT 5 的 `$share/{group}/{filter}`；组内成员由各节点对等维护，发布时按消息 ID 做确定性选择，只有被选中的成员收到消息。共享订阅不补发保留消息、不缓存离线消息。

## 七、高密度部署参考（10 万+ 连接）

单节点 16C/32G 的容量结论、压测方法与内核参数见仓库根目录 `CAPACITY-ASSESSMENT-16C32G.md`，要点：

- **JDK 参数**：`-Xms18g -Xmx18g -XX:MaxDirectMemorySize=6g -XX:+UseG1GC -XX:ActiveProcessorCount=16 -Dreactor.netty.ioWorkerCount=16`，在 `docker-compose.yml` 的 `JAVA_OPTS` 中按宿主机内存调整后取消注释。
- **连接上限**：宿主机 `nofile` 与容器 `ulimits.nofile` 均需 ≥ 1,048,576；Docker bridge 模式下同步调大 `nf_conntrack_max`，超过 5 万连接建议改用 `network_mode: host`。
- **业务参数**：高密度场景将 `max-outbound-buffer` 收紧到 64–128、`max-inflight-messages` 收紧到 32–64、`max-offline-messages` 收紧到 20–50。
- **集群模式**：每节点建议 5 万连接（3 节点合计 15 万），超过后全量同步与 JSON+Base64 编码开销会明显上升。

## 八、压测验收

在目标硬件上按「纯连接 / 低频遥测 / 高频 / 三节点集群」矩阵运行 `scripts/load-test.ps1`，记录 P99 发布与 ACK 延迟、CPU、堆、GC 暂停、丢弃消息数与故障切换时间：

```powershell
# 单节点 1 万连接，每客户端每 5 秒发一条 256 B QoS1 消息
./scripts/load-test.ps1 -Host 127.0.0.1 -Port 1883 -Clients 10000 -Count 20 -Interval 5000 -Qos 1 -Size 256

# 三节点集群：分别指向三个接入地址，核对跨节点投递与重连恢复
./scripts/load-test.ps1 -Host 127.0.0.1 -Port 1883 -Clients 5000 -Count 100 -Interval 1000 -Qos 1
```

脚本基于 `emqtt/emqtt-bench` 容器，无需在本机安装 Erlang。验收门槛建议：P99 发布延迟 < 200 ms、堆稳定无持续增长、故障切换 < 5 s、按 `messageId` 对账无静默丢失。未实测的数字在容量文档中统一标注为「估算」。
