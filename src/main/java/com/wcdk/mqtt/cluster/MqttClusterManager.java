package com.wcdk.mqtt.cluster;

import java.io.File;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttBrokerMessage;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionListener;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import com.wcdk.mqtt.core.MqttTopicMatcher;
import io.netty.channel.ChannelOption;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.NettyInbound;
import reactor.netty.NettyOutbound;
import reactor.netty.tcp.TcpClient;

/***
* MQTT 集群管理器：所有节点对等，无主从之分，负责对等连接维护、心跳保活、事件路由与状态同步。
* @author wcdk
***/
@Component
public class MqttClusterManager implements SmartLifecycle, MqttSessionListener {

    private static final Logger log = LoggerFactory.getLogger(MqttClusterManager.class);

    /** 新节点全量同步时每批下发的会话/保留消息数量，降低帧数与缓冲压力 */
    private static final int STATE_SYNC_BATCH_SIZE = 100;

    /** 集群编解码线程池默认线程数，配置为 0 时按 CPU 自动计算并限制在 2–4 */
    private static final int DEFAULT_CODEC_THREADS = Math.max(2,
            Math.min(4, Runtime.getRuntime().availableProcessors()));

    private final MqttProperties properties;
    private final MqttSessionRegistry registry;
    private final ObjectMapper objectMapper;

    /** 对等节点按 nodeId 索引的活动连接 */
    private final ConcurrentMap<String, MqttClusterPeer> peers = new ConcurrentHashMap<>();
    /** 已知节点状态视图，断开后保留用于控制台展示 */
    private final ConcurrentMap<String, ClusterNodeState> nodeStates = new ConcurrentHashMap<>();
    /** 探测到的本机地址集合，避免自我连接反复重拨 */
    private final Set<String> selfAddresses = ConcurrentHashMap.newKeySet();

    private final MqttClusterServer clusterServer;

    private volatile String nodeId;
    private volatile String advertisedAddress;
    private volatile ScheduledExecutorService scheduler;
    /** 入站事件解析/路由线程池，避免 JSON/Base64 解码占用集群事件循环 */
    private volatile ExecutorService inboundExecutor;
    /** 出站负载构造/JSON 编码线程池，避免编码占用 MQTT 与集群事件循环 */
    private volatile ExecutorService outboundExecutor;
    private volatile boolean running;
    /** 上一次记录的多数派状态，用于只在状态翻转时输出日志 */
    private volatile boolean quorumAvailable = true;
    /** 对等节点暂不可达时按节点暂存的发布消息，重连后补发，避免跨节点消息静默丢失 */
    private final Map<String, PendingPublishQueue> pendingPeerPublishes = new ConcurrentHashMap<>();
    /** 拨号失败的指数退避状态，键为对等地址 */
    private final ConcurrentMap<String, DialBackoff> dialBackoffs = new ConcurrentHashMap<>();
    /** 未拼装完成的会话快照分片，键为客户端 ID + 版本 + 属主 */
    private final ConcurrentMap<String, SnapshotFragments> sessionFragmentBuffer = new ConcurrentHashMap<>();
    /** 因缓冲容量不足丢弃的跨节点发布消息数 */
    private final AtomicLong droppedClusterPublishes = new AtomicLong();
    /** 保留消息全量广播次数，供控制台观测 */
    private final AtomicLong retainedBroadcastCount = new AtomicLong();
    /** 普通消息定向转发次数，供控制台观测 */
    private final AtomicLong directedBroadcastCount = new AtomicLong();
    /** 因超过单帧上限被断开的数据帧数，供控制台观测 */
    private final AtomicLong oversizedFrames = new AtomicLong();
    /** 解析失败的集群帧总数，供控制台观测 */
    private final AtomicLong malformedFrames = new AtomicLong();
    /** 集群服务端/客户端 TLS 上下文，未启用 TLS 时为空 */
    private volatile SslContext clusterServerSslContext;
    private volatile SslContext clusterClientSslContext;

    public MqttClusterManager(MqttProperties properties,
                              MqttSessionRegistry registry,
                              ObjectMapper objectMapper) {
        this.properties = properties;
        this.registry = registry;
        this.objectMapper = objectMapper;
        this.clusterServer = new MqttClusterServer(properties, this);
        // 节点 ID 在构造期解析：所有单例先于 SmartLifecycle.start 创建，
        // 从而保证 MQTT 接入服务启动时能读到同一份节点 ID，不依赖 Bean 启动顺序
        resolveNodeId();
        // 注册为会话监听器，把本节点会话变更同步给对等节点
        registry.addSessionListener(this);
    }

    /***
    * 启动集群通道与对等拨号扫描。
    * @author wcdk
    ***/
    @Override
    public void start() {
        if (!properties.getCluster().isEnabled()) {
            log.info("集群功能已在配置中关闭，当前节点以单实例模式运行");
            return;
        }
        resolveAdvertisedAddress();
        if (properties.getCluster().isRequireAuth() && clusterUsername() == null) {
            throw new IllegalStateException("集群已启用但未配置认证凭据：请设置 wcdk.mqtt.cluster.username/password，"
                    + "或在确认网络已隔离后显式设置 wcdk.mqtt.cluster.require-auth=false");
        }
        initTlsContexts();
        initClusterExecutors();
        clusterServer.bind(clusterServerSslContext);
        // 单守护线程周期扫描未覆盖的对等地址并重拨
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "mqtt-cluster-redial");
            thread.setDaemon(true);
            return thread;
        });
        long reconnectDelay = Math.max(1000L, properties.getCluster().getReconnectDelayMillis());
        scheduler.scheduleWithFixedDelay(this::redialSweep, reconnectDelay, reconnectDelay, TimeUnit.MILLISECONDS);
        running = true;
        // 启动后立即执行一轮拨号，不等待首个周期
        redialSweep();
        int expected = expectedNodeCount();
        if (properties.getCluster().isQuorumEnabled() && expected % 2 == 0) {
            log.warn("集群固定成员数为偶数（{}），多数派阈值为 {}，任一节点离线即失去写能力，建议使用奇数成员",
                    expected, quorumSize());
        }
        quorumAvailable = hasQuorum();
        log.info("集群功能启动成功，节点ID：{}，集群端口：{}，公布地址：{}，对等节点数：{}，固定成员数：{}，多数派阈值：{}，当前可达：{}",
                nodeId, clusterServer.port(), advertisedAddress, properties.getCluster().getPeers().size(),
                expected, quorumSize(), reachableNodeCount());
    }

    /***
    * 停止集群，关闭全部对等连接与拨号线程。
    * @author wcdk
    ***/
    @Override
    public void stop() {
        running = false;
        ScheduledExecutorService currentScheduler = scheduler;
        if (currentScheduler != null) {
            currentScheduler.shutdownNow();
            scheduler = null;
        }
        peers.values().forEach(MqttClusterPeer::close);
        peers.clear();
        pendingPeerPublishes.clear();
        dialBackoffs.clear();
        nodeStates.values().forEach(state -> state.setConnected(false));
        clusterServer.dispose();
        clusterServerSslContext = null;
        clusterClientSslContext = null;
        shutdownExecutor(inboundExecutor);
        inboundExecutor = null;
        shutdownExecutor(outboundExecutor);
        outboundExecutor = null;
        log.info("集群功能已停止");
    }

    /***
    * 初始化集群通道 TLS 上下文：配置信任 CA 时服务端强制校验客户端证书，实现双向认证。
    * 未启用 TLS 时两个上下文均为空，连接保持明文。
    * @author wcdk
    ***/
    private void initTlsContexts() {
        if (!properties.getCluster().isTlsEnabled()) {
            return;
        }
        File certFile = requireSslFile(properties.getCluster().getTlsCertPath(), "tls-cert-path");
        File keyFile = requireSslFile(properties.getCluster().getTlsKeyPath(), "tls-key-path");
        String trustPath = properties.getCluster().getTlsTrustCertPath();
        File trustFile = trustPath == null || trustPath.isBlank() ? null : requireSslFile(trustPath, "tls-trust-cert-path");
        try {
            SslContextBuilder serverBuilder = SslContextBuilder.forServer(certFile, keyFile);
            if (trustFile != null) {
                // 配置互信 CA 时要求客户端证书，防止任意节点接入集群端口
                serverBuilder.trustManager(trustFile).clientAuth(ClientAuth.REQUIRE);
            }
            clusterServerSslContext = serverBuilder.build();
            SslContextBuilder clientBuilder = SslContextBuilder.forClient()
                    .keyManager(certFile, keyFile);
            if (trustFile != null) {
                clientBuilder.trustManager(trustFile);
            }
            clusterClientSslContext = clientBuilder.build();
            log.info("集群通道 TLS 已启用，双向认证：{}", trustFile != null);
        } catch (Exception ex) {
            throw new IllegalStateException("集群通道 TLS 上下文初始化失败：" + ex.getMessage(), ex);
        }
    }

    /***
    * 校验 TLS 证书文件存在，缺失时快速失败避免以明文误启动。
    * @author wcdk
    * @param path 文件路径
    * @param name 配置项名称
    * @return 证书文件
    ***/
    private File requireSslFile(String path, String name) {
        if (path == null || path.isBlank()) {
            throw new IllegalStateException("集群通道已启用 TLS，但未配置 " + name);
        }
        File file = new File(path.trim());
        if (!file.isFile()) {
            throw new IllegalStateException("集群通道 TLS 文件不存在，配置项：" + name + "，路径：" + file.getAbsolutePath());
        }
        return file;
    }

    /***
    * 初始化集群编解码线程池：入站与出站分离，避免大批量编码阻塞入站事件处理。
    * @author wcdk
    ***/
    private void initClusterExecutors() {
        int configured = properties.getCluster().getCodecThreads();
        int workers = configured > 0 ? configured : DEFAULT_CODEC_THREADS;
        inboundExecutor = Executors.newFixedThreadPool(workers, daemonThreadFactory("mqtt-cluster-inbound"));
        outboundExecutor = Executors.newFixedThreadPool(workers, daemonThreadFactory("mqtt-cluster-outbound"));
        log.info("集群编解码线程池已启动，每池线程数：{}", workers);
    }

    private ThreadFactory daemonThreadFactory(String prefix) {
        AtomicInteger sequence = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private void shutdownExecutor(ExecutorService executor) {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public String nodeId() {
        return nodeId;
    }

    public String advertisedAddress() {
        return advertisedAddress;
    }

    /***
    * 集群通道认证用户名，未配置返回 null（不启用认证）。
    * @author wcdk
    * @return 用户名
    ***/
    String clusterUsername() {
        String username = properties.getCluster().getUsername();
        return username == null || username.isBlank() ? null : username;
    }

    /***
    * 集群通道认证密码，未配置返回空串。
    * @author wcdk
    * @return 密码
    ***/
    String clusterPassword() {
        String password = properties.getCluster().getPassword();
        return password == null ? "" : password;
    }

    /***
    * 返回对等节点状态快照列表，供管理接口展示。
    * @author wcdk
    * @return 节点状态列表
    ***/
    public List<ClusterNodeState> nodes() {
        return new ArrayList<>(nodeStates.values());
    }

    public int connectedPeerCount() {
        int count = 0;
        for (MqttClusterPeer peer : peers.values()) {
            if (!peer.isClosed()) {
                count++;
            }
        }
        return count;
    }

    /***
    * 集群固定成员数（含本节点）。优先取配置的 expected-nodes，
    * 未配置时按 peers 非空数量 + 1 计算，避免依赖动态发现结果。
    * @author wcdk
    * @return 固定成员数
    ***/
    public int expectedNodeCount() {
        int configured = properties.getCluster().getExpectedNodes();
        if (configured > 0) {
            return configured;
        }
        int peers = 0;
        List<String> addresses = properties.getCluster().getPeers();
        if (addresses != null) {
            for (String address : addresses) {
                if (address != null && !address.isBlank()) {
                    peers++;
                }
            }
        }
        return peers + 1;
    }

    /***
    * 多数派阈值：固定成员数的过半加一。
    * @author wcdk
    * @return 多数派所需节点数
    ***/
    public int quorumSize() {
        return expectedNodeCount() / 2 + 1;
    }

    /***
    * 当前可达节点数（含本节点）。
    * @author wcdk
    * @return 可达节点数
    ***/
    public int reachableNodeCount() {
        return connectedPeerCount() + 1;
    }

    /***
    * 是否达成多数派。单实例或关闭集群、关闭多数派校验时恒为 true。
    * @author wcdk
    * @return 达成多数派返回 true
    ***/
    public boolean hasQuorum() {
        if (!properties.getCluster().isEnabled() || !properties.getCluster().isQuorumEnabled()) {
            return true;
        }
        return reachableNodeCount() >= quorumSize();
    }

    /***
    * 重新计算多数派状态，仅在翻转时输出中文日志。
    * @author wcdk
    ***/
    private void refreshQuorumState() {
        if (!properties.getCluster().isEnabled() || !properties.getCluster().isQuorumEnabled()) {
            quorumAvailable = true;
            return;
        }
        boolean current = hasQuorum();
        if (current == quorumAvailable) {
            return;
        }
        quorumAvailable = current;
        if (current) {
            log.info("集群已恢复多数派，写能力恢复，可达节点：{}，多数派阈值：{}，固定成员数：{}",
                    reachableNodeCount(), quorumSize(), expectedNodeCount());
        } else {
            log.warn("集群未达成多数派，本节点进入只读模式，拒绝新连接与持久写入，可达节点：{}，多数派阈值：{}，固定成员数：{}",
                    reachableNodeCount(), quorumSize(), expectedNodeCount());
        }
    }

    /***
    * 入站集群连接处理（被动接受的连接）。
    * @author wcdk
    * @param inbound 入站通道
    * @param outbound 出站通道
    * @return 读写组合 Mono
    ***/
    public Mono<Void> handleConnection(NettyInbound inbound, NettyOutbound outbound) {
        return wire(inbound, outbound, false, null);
    }

    /***
    * 建立单条对等连接的读写链路：先发握手，读入按行解析事件，结束后注销对等节点。
    * @author wcdk
    * @param inbound 入站通道
    * @param outbound 出站通道
    * @param dialed 是否为本节点主动拨号
    * @param targetAddress 拨号目标地址 host:port
    * @return 读写组合 Mono
    ***/
    Mono<Void> wire(NettyInbound inbound, NettyOutbound outbound, boolean dialed, String targetAddress) {
        Connection[] holder = new Connection[1];
        inbound.withConnection(connection -> holder[0] = connection);
        Connection connection = holder[0];
        Executor codecExecutor = outboundExecutor != null ? outboundExecutor : Runnable::run;
        MqttClusterPeer peer = new MqttClusterPeer(connection, this, objectMapper, nodeId, dialed, targetAddress,
                codecExecutor, properties.getCluster().getEventQueueCapacity());
        // 每个连接独立的有序队列：同一节点的入站事件保持顺序，JSON/Base64 解码在工作线程执行
        SerialTaskQueue inboundQueue = new SerialTaskQueue(
                inboundExecutor != null ? inboundExecutor : Runnable::run,
                properties.getCluster().getEventQueueCapacity(),
                "peer-in-" + System.identityHashCode(peer));

        // 心跳靠写空闲触发，超时靠读空闲断链，均无需额外订阅
        long heartbeatInterval = Math.max(1000L, properties.getCluster().getHeartbeatIntervalMillis());
        long nodeTimeout = Math.max(heartbeatInterval * 2, properties.getCluster().getNodeTimeoutMillis());
        connection.onWriteIdle(heartbeatInterval, peer::sendHeartbeat);
        connection.onReadIdle(nodeTimeout, () -> {
            log.warn("集群节点心跳超时断开连接，节点ID：{}，超时毫秒：{}", peer.remoteNodeId(), nodeTimeout);
            peer.close();
        });

        // 连接建立即发起握手
        peer.sendHello();

        Mono<Void> writeMono = outbound.sendObject(peer.outboundSink().asFlux())
                .then()
                .doFinally(signalType -> peer.close());
        Mono<Void> readMono = inbound.receive()
                .asString(StandardCharsets.UTF_8)
                .doOnNext(line -> {
                    if (line == null || line.isBlank()) {
                        return;
                    }
                    // 在事件循环上只刷新活跃时间，解析与路由交给有序工作队列
                    peer.touch();
                    if (!inboundQueue.submit(() -> handleLine(peer, line))) {
                        log.warn("集群入站处理队列已满，断开对等连接，远端节点：{}，队列任务数：{}",
                                peer.remoteNodeId(), properties.getCluster().getEventQueueCapacity());
                        peer.close();
                    }
                })
                .doFinally(signalType -> {
                    inboundQueue.close();
                    peer.outboundSink().tryEmitComplete();
                    onPeerClosed(peer);
                })
                .then();
        return Mono.when(writeMono, readMono);
    }

    /***
    * 解析并路由一行集群事件，解析失败仅告警不影响连接。
    * @author wcdk
    * @param peer 所属对等连接
    * @param line 一行 JSON 文本
    ***/
    private void handleLine(MqttClusterPeer peer, String line) {
        if (line == null || line.isBlank()) {
            return;
        }
        ClusterEvent event;
        try {
            event = objectMapper.readValue(line, ClusterEvent.class);
        } catch (Exception ex) {
            log.warn("集群事件解析失败，远端节点：{}，异常信息：{}", peer.remoteNodeId(), ex.getMessage());
            // 滑动窗口内的非法帧累计超阈值即断开，避免单连接持续注入垃圾数据消耗解析线程
            malformedFrames.incrementAndGet();
            if (peer.recordMalformedFrame()) {
                log.warn("集群非法帧超过窗口阈值，断开对等连接，远端节点：{}，窗口毫秒：{}",
                        peer.remoteNodeId(), MqttClusterPeer.MALFORMED_FRAME_WINDOW_MILLIS);
                peer.close();
            }
            return;
        }
        if (event == null || event.type() == null) {
            return;
        }
        try {
            routeEvent(peer, event);
        } catch (RuntimeException ex) {
            log.warn("集群事件处理失败，事件类型：{}，远端节点：{}，异常信息：{}",
                    event.type(), peer.remoteNodeId(), ex.getMessage());
        }
    }

    /***
    * 按事件类型分发处理。
    * @author wcdk
    * @param peer 对等连接
    * @param event 事件
    ***/
    private void routeEvent(MqttClusterPeer peer, ClusterEvent event) {
        if (event.type() == ClusterEventType.HELLO || event.type() == ClusterEventType.HELLO_ACK) {
            // 握手报文每类只允许一次，认证后再收到握手视为协议违规或伪造
            if (!peer.markHandshakeSeen(event.type())) {
                log.warn("集群连接重复发送握手报文已断开，远端节点：{}，类型：{}",
                        peer.remoteNodeId(), event.type());
                peer.close();
                return;
            }
        } else if (!peer.isAuthenticated()) {
            // 认证前只允许握手报文，任何业务事件都不得进入路由，防止未认证注入
            log.warn("集群连接在完成握手认证前发送事件已丢弃并断开，远端地址：{}，事件类型：{}",
                    peer.advertisedAddress(), event.type());
            peer.close();
            return;
        } else if (!isTrustedOrigin(peer, event)) {
            // 认证后仍校验事件来源：报文声明的发送方必须与本连接握手身份一致，防止伪造第三方节点事件
            log.warn("集群事件来源与连接身份不一致，已丢弃并断开，连接节点：{}，声明来源：{}，事件类型：{}",
                    peer.remoteNodeId(), event.from(), event.type());
            peer.close();
            return;
        }
        Map<String, Object> payload = event.payload();
        switch (event.type()) {
            case HELLO, HELLO_ACK -> handleHello(peer, payload, event.type());
            case HEARTBEAT -> {
                ClusterNodeState state = nodeStates.get(peer.remoteNodeId());
                if (state != null) {
                    state.setLastSeenAt(Instant.now());
                }
            }
            case PUBLISH -> handleClusterPublish(payload);
            case SESSION_UPSERT -> handleSessionUpsert(peer, payload);
            case SESSION_BATCH -> handleSessionBatch(peer, payload);
            case SESSION_TOMBSTONE_BATCH -> handleSessionTombstoneBatch(payload);
            case SESSION_CLAIM -> handleSessionClaim(payload);
            case SESSION_REMOVE -> handleSessionRemove(payload);
            case KICK -> handleKick(payload);
            case RETAINED_SYNC -> handleRetainedSync(payload);
            case SESSION_OFFLINE_TRANSFER -> handleOfflineTransfer(payload);
            case OFFLINE_CLEAR -> {
                Object clientId = payload.get("clientId");
                if (clientId != null) {
                    registry.clearPendingOffline(clientId.toString());
                }
            }
            default -> log.debug("忽略未处理的集群事件类型：{}", event.type());
        }
    }

    /***
    * 校验事件来源与连接握手身份是否一致。
    * @author wcdk
    * @param peer 对等连接
    * @param event 事件
    * @return 一致返回 true
    ***/
    private static boolean isTrustedOrigin(MqttClusterPeer peer, ClusterEvent event) {
        String remoteNodeId = peer.remoteNodeId();
        return remoteNodeId != null && remoteNodeId.equals(event.from());
    }

    /***
    * 校验快照属主是否与连接身份一致：全量同步只下发本节点会话，
    * 因此非本连接节点声明的快照一律视为伪造。
    * @author wcdk
    * @param peer 对等连接，为 null 时不校验（仅测试直接调用）
    * @param snapshot 会话快照
    * @return 属主一致或未声明属主返回 true
    ***/
    private static boolean isTrustedSnapshotOwner(MqttClusterPeer peer, MqttSession.SessionSnapshot snapshot) {
        if (peer == null) {
            return true;
        }
        String ownerNodeId = snapshot.getOwnerNodeId();
        return ownerNodeId == null || ownerNodeId.isBlank()
                || ownerNodeId.equals(peer.remoteNodeId());
    }

    /***
    * 处理握手报文：登记远端身份，按规则消解重复连接，仅对 HELLO 回复应答避免互相刷屏。
    * @author wcdk
    * @param peer 对等连接
    * @param payload 握手负载
    * @param eventType 事件类型
    ***/
    private void handleHello(MqttClusterPeer peer, Map<String, Object> payload, ClusterEventType eventType) {
        Object nodeIdValue = payload.get("nodeId");
        if (nodeIdValue == null || nodeIdValue.toString().isBlank()) {
            log.warn("集群握手缺少节点 ID，远端地址：{}", peer.advertisedAddress());
            peer.close();
            return;
        }
        if (!authenticatePeer(payload)) {
            log.warn("集群握手认证失败已拒绝连接，远端节点：{}，远端地址：{}",
                    nodeIdValue, peer.advertisedAddress());
            peer.close();
            return;
        }
        peer.markAuthenticated();
        peer.setRemoteFrameLimit(payload.get("maxFrameBytes"));
        String remoteNodeId = nodeIdValue.toString();
        String advertised = payload.get("advertiseAddress") == null ? null : payload.get("advertiseAddress").toString();
        if (remoteNodeId.equals(nodeId)) {
            // 拨到自己：记录为自地址，避免重复重拨
            log.debug("检测到本机自我连接，已关闭，目标地址：{}", peer.targetAddress());
            if (peer.targetAddress() != null) {
                selfAddresses.add(peer.targetAddress());
            }
            peer.close();
            return;
        }
        boolean firstRegistration = peer.remoteNodeId() == null;
        peer.setRemoteIdentity(remoteNodeId, advertised);
        if (eventType == ClusterEventType.HELLO) {
            peer.sendHelloAck();
        }

        if (!registerPeer(peer, firstRegistration)) {
            return;
        }
    }

    /***
    * 握手后按连接级 FIFO 依次执行全量状态同步与积压补发：
    * 二者与实时事件共用同一顺序域，保证「全量同步 → 补发 → 实时事件」不乱序。
    * 快照构造与 Base64 编码在连接工作线程执行，不阻塞入站事件循环。
    * @author wcdk
    * @param peer 对等连接
    * @param firstRegistration 是否为本连接首次登记
    ***/
    private void submitPostHandshake(MqttClusterPeer peer, boolean firstRegistration) {
        Runnable task = () -> {
            if (peer.isClosed()) {
                return;
            }
            if (firstRegistration && !sendStateSync(peer)) {
                peer.close();
                return;
            }
            flushPendingPublishes(peer);
        };
        if (!peer.submitOrdered(task)) {
            log.warn("集群握手后状态同步任务提交失败，远端节点：{}", peer.remoteNodeId());
        }
    }

    /***
    * 登记对等连接，重复连接按「节点 ID 较小方保留自己拨出的连接」消解。
    * @author wcdk
    * @param peer 待登记连接
    * @param firstRegistration 是否为本连接首次登记
    * @return 登记成功返回 true（可继续使用该连接）
    ***/
    private boolean registerPeer(MqttClusterPeer peer, boolean firstRegistration) {
        String remoteNodeId = peer.remoteNodeId();
        if (remoteNodeId == null) {
            return false;
        }
        // 与 broadcastPublish 共用 peer 监视器：登记期间到达的实时发布必须排在
        // 「全量同步 → 补发」有序任务之后入队，避免实时事件抢跑到补发消息之前。
        synchronized (peer) {
            // 先关闭发布闸门再登记到 peers：此后实时发布先入缓冲，直到积压补发完成
            peer.closePublishGate();
            boolean keepSelfDialed = nodeId.compareTo(remoteNodeId) < 0;
            // 双向互拨时两个线程可能同时登记，用 compute 原子保证每个节点只保留一条连接
            MqttClusterPeer[] replacedHolder = new MqttClusterPeer[1];
            boolean[] acceptedHolder = new boolean[1];
            peers.compute(remoteNodeId, (id, existing) -> {
                if (existing != null && existing != peer && !existing.isClosed()) {
                    if (peer.isDialed() != keepSelfDialed) {
                        // 按节点 ID 字典序保留约定方向的连接，丢弃当前连接
                        acceptedHolder[0] = false;
                        return existing;
                    }
                    replacedHolder[0] = existing;
                }
                acceptedHolder[0] = true;
                return peer;
            });
            if (!acceptedHolder[0]) {
                log.info("发现重复的集群连接，丢弃后建立的一条，节点ID：{}，本方主动拨号：{}",
                        remoteNodeId, peer.isDialed());
                peer.close();
                return false;
            }
            MqttClusterPeer replacedPeer = replacedHolder[0];
            if (replacedPeer != null) {
                log.info("发现重复的集群连接，替换既有连接，节点ID：{}", remoteNodeId);
                replacedPeer.close();
            }
            boolean replaced = replacedPeer != null;
            // 节点状态同样原子维护，避免并发登记互相覆盖
            nodeStates.compute(remoteNodeId, (id, existingState) -> {
                ClusterNodeState current = existingState == null ? new ClusterNodeState() : existingState;
                current.setNodeId(id);
                current.setAddress(peer.advertisedAddress());
                current.setConnected(true);
                current.setDialed(peer.isDialed());
                current.setLastSeenAt(Instant.now());
                // 以“离线 -> 在线”作为新连接起点，重连后 connectedAt 必须刷新
                if (!current.isConnected() || replaced) {
                    current.setConnectedAt(Instant.now());
                }
                return current;
            });
            log.info("集群节点已连接，节点ID：{}，地址：{}，本方主动拨号：{}",
                    remoteNodeId, peer.advertisedAddress(), peer.isDialed());
            refreshQuorumState();
            // 全量同步与积压补发按连接级 FIFO 提交，实时事件不会插到二者之前
            submitPostHandshake(peer, firstRegistration);
            return true;
        }
    }

    /***
    * 对等连接终止时注销节点状态。
    * @author wcdk
    * @param peer 结束的连接
    ***/
    private void onPeerClosed(MqttClusterPeer peer) {
        peer.markClosed();
        String remoteNodeId = peer.remoteNodeId();
        if (remoteNodeId == null || !peers.remove(remoteNodeId, peer)) {
            return;
        }
        // 与 registerPeer 的 peers -> nodeStates 顺序配合：若新连接已登记 peers，
        // 此处必须保留其在线状态，避免旧连接关闭把新连接误标为离线
        nodeStates.computeIfPresent(remoteNodeId, (id, state) -> {
            MqttClusterPeer current = peers.get(remoteNodeId);
            if (current != null && !current.isClosed()) {
                return state;
            }
            state.setConnected(false);
            return state;
        });
        log.info("集群节点连接断开，节点ID：{}", remoteNodeId);
        refreshQuorumState();
    }

    /***
    * 清理超过 TTL 的离线节点状态，避免节点视图与风险面板长期保留已下线节点。
    * @author wcdk
    * @param now 当前时刻，便于测试注入
    * @return 被清理的节点数
    ***/
    int pruneStaleNodeStates(Instant now) {
        long ttlHours = Math.max(1L, properties.getCluster().getNodeStateTtlHours());
        Instant threshold = now.minusSeconds(ttlHours * 3600L);
        int[] removed = new int[1];
        nodeStates.entrySet().removeIf(entry -> {
            ClusterNodeState state = entry.getValue();
            if (state.isConnected() || peers.containsKey(entry.getKey())) {
                return false;
            }
            Instant lastSeen = state.getLastSeenAt();
            if (lastSeen == null || lastSeen.isBefore(threshold)) {
                removed[0]++;
                return true;
            }
            return false;
        });
        return removed[0];
    }

    /***
    * 向新连接同步保留消息与本地会话快照。
    * @author wcdk
    * @param peer 对等连接
    ***/
    private boolean sendStateSync(MqttClusterPeer peer) {
        return sendSyncBatches(peer, ClusterEventType.RETAINED_SYNC, "messages",
                registry.retainedStore().entries().stream()
                        .map(entry -> messagePayload(entry.message(), entry.version())).iterator())
                && sendSyncBatches(peer, ClusterEventType.SESSION_BATCH, "snapshots",
                registry.sessions().stream()
                        .map(MqttSession::snapshot)
                        .flatMap(snapshot -> splitSnapshot(snapshot, peer.remoteFrameLimit()).stream())
                        .iterator())
                && sendSyncBatches(peer, ClusterEventType.SESSION_TOMBSTONE_BATCH, "tombstones",
                registry.removedSnapshotEntries().stream()
                        .map(entry -> Map.of("clientId", entry.clientId(), "version", entry.version())).iterator());
    }

    /** 在连接的有序发送任务内编码，按接收端帧上限发送同步批次。 */
    private boolean sendSyncBatches(MqttClusterPeer peer, ClusterEventType type,
                                    String key, java.util.Iterator<?> entries) {
        int limit = peer.remoteFrameLimit();
        int budget = Math.min(properties.getCluster().getStateSyncBatchBytes(), limit);
        List<Object> batch = new ArrayList<>(STATE_SYNC_BATCH_SIZE);
        try {
            int envelope = objectMapper.writeValueAsBytes(
                    new ClusterEvent(type, nodeId, Map.of(key, List.of()))).length;
            long bytes = envelope;
            while (entries.hasNext()) {
                Object entry = entries.next();
                int entryBytes = objectMapper.writeValueAsBytes(entry).length;
                if ((long) envelope + entryBytes > limit) {
                    log.warn("集群同步单条记录超出对端帧上限，节点：{}，类型：{}，字节数：{}，上限：{}",
                            peer.remoteNodeId(), type, (long) envelope + entryBytes, limit);
                    return false;
                }
                if (shouldFlushBatch(batch.size(), bytes, entryBytes + 1, budget)) {
                    if (!peer.sendSyncFrame(type, Map.of(key, batch))) {
                        return false;
                    }
                    batch.clear();
                    bytes = envelope;
                }
                bytes += entryBytes + (batch.isEmpty() ? 0L : 1L);
                batch.add(entry);
            }
            return batch.isEmpty() || peer.sendSyncFrame(type, Map.of(key, batch));
        } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
            log.warn("集群同步编码失败，节点：{}，类型：{}", peer.remoteNodeId(), type, ex);
            return false;
        }
    }

    /***
    * 把单个超大会话快照按消息列表拆成多个片段，使每片都能装进对端单帧。
    * 小快照直接返回原对象；无法拆开的巨大订阅元数据仍由调用方按超限处理。
    * @author wcdk
    * @param snapshot 会话快照
    * @param frameLimit 对端单帧上限
    * @return 快照片段列表
    ***/
    List<MqttSession.SessionSnapshot> splitSnapshot(MqttSession.SessionSnapshot snapshot, int frameLimit) {
        try {
            int envelope = objectMapper.writeValueAsBytes(
                    new ClusterEvent(ClusterEventType.SESSION_BATCH, nodeId,
                            Map.of("snapshots", List.of()))).length;
            int budget = Math.max(1024, frameLimit - envelope - 256);
            if (objectMapper.writeValueAsBytes(snapshot).length <= budget) {
                return List.of(snapshot);
            }
            List<MqttSession.SessionSnapshot> fragments = new ArrayList<>();
            MqttSession.SessionSnapshot current = emptyFragment(snapshot);
            int currentBytes = objectMapper.writeValueAsBytes(current).length;
            List<List<MqttSession.SnapshotMessage>> lists = List.of(
                    snapshot.getOutboundPending(), snapshot.getInboundQos2(), snapshot.getOfflineQueue());
            for (List<MqttSession.SnapshotMessage> list : lists) {
                if (list == null) {
                    continue;
                }
                for (MqttSession.SnapshotMessage message : list) {
                    int messageBytes = objectMapper.writeValueAsBytes(message).length + 8;
                    if (currentBytes + messageBytes > budget && !isEmptyFragment(current)) {
                        fragments.add(current);
                        current = emptyFragment(snapshot);
                        currentBytes = objectMapper.writeValueAsBytes(current).length;
                    }
                    if (list == snapshot.getOutboundPending()) {
                        current.getOutboundPending().add(message);
                    } else if (list == snapshot.getInboundQos2()) {
                        current.getInboundQos2().add(message);
                    } else {
                        current.getOfflineQueue().add(message);
                    }
                    currentBytes += messageBytes;
                }
            }
            fragments.add(current);
            if (fragments.size() == 1) {
                return List.of(snapshot);
            }
            for (int i = 0; i < fragments.size(); i++) {
                fragments.get(i).setFragmentIndex(i);
                fragments.get(i).setFragmentCount(fragments.size());
            }
            log.debug("会话快照已分片，客户端ID：{}，片数：{}，原字节数：{}",
                    snapshot.getClientId(), fragments.size(), objectMapper.writeValueAsBytes(snapshot).length);
            return fragments;
        } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
            log.warn("会话快照分片编码失败，客户端ID：{}", snapshot.getClientId(), ex);
            return List.of(snapshot);
        }
    }

    private static MqttSession.SessionSnapshot emptyFragment(MqttSession.SessionSnapshot source) {
        MqttSession.SessionSnapshot fragment = new MqttSession.SessionSnapshot();
        fragment.setClientId(source.getClientId());
        fragment.setCleanSession(source.isCleanSession());
        fragment.setProtocolLevel(source.getProtocolLevel());
        fragment.setSessionExpirySeconds(source.getSessionExpirySeconds());
        fragment.setUsername(source.getUsername());
        fragment.setOwnerNodeId(source.getOwnerNodeId());
        fragment.setStateVersion(source.getStateVersion());
        fragment.setOnline(source.isOnline());
        // 订阅元数据在各片重复携带，接收方按第一片恢复即可，避免丢失订阅
        if (source.getSubscriptions() != null) {
            fragment.setSubscriptions(new LinkedHashMap<>(source.getSubscriptions()));
        }
        if (source.getPublishedTopics() != null) {
            fragment.setPublishedTopics(new ArrayList<>(source.getPublishedTopics()));
        }
        return fragment;
    }

    private static boolean isEmptyFragment(MqttSession.SessionSnapshot fragment) {
        return fragment.getOutboundPending().isEmpty()
                && fragment.getInboundQos2().isEmpty()
                && fragment.getOfflineQueue().isEmpty();
    }

    /** 已有记录且达到条数或字节预算时，先发送当前批次。 */
    static boolean shouldFlushBatch(int batchSize, long currentBytes, int itemBytes, int budget) {
        return batchSize > 0 && (batchSize >= STATE_SYNC_BATCH_SIZE || currentBytes + itemBytes > budget);
    }

    /***
    * 处理来自集群的发布消息，仅本地投递不再回环广播。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleClusterPublish(Map<String, Object> payload) {
        MqttBrokerMessage message = decodeMessage(payload);
        if (message == null) {
            return;
        }
        Object target = payload.get("targetClientId");
        if (target != null && !target.toString().isBlank()) {
            deliverToClient(target.toString(), message);
            return;
        }
        if (!MqttTopicMatcher.isValidTopicName(message.topic())) {
            return;
        }
        Long retainedVersion = parseVersion(payload.get("retainedVersion"));
        registry.deliver(message, retainedVersion);
    }

    /***
    * 解析事件负载中的版本号，缺失或非法时返回 null。
    * @author wcdk
    * @param value 负载值
    * @return 版本号或 null
    ***/
    private static Long parseVersion(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof String text) {
            try {
                return Long.parseLong(text.trim());
            } catch (NumberFormatException ex) {
                return null;
            }
        }
        return null;
    }

    /***
    * 点对点投递给指定客户端。
    * @author wcdk
    * @param clientId 目标客户端 ID
    * @param message 消息
    ***/
    private void deliverToClient(String clientId, MqttBrokerMessage message) {
        MqttSession session = registry.findByClientId(clientId);
        if (session == null) {
            return;
        }
        int subscriptionQos = session.maxSubscriptionQos(message.topic());
        int deliveryQos = subscriptionQos < 0
                ? message.qos()
                : MqttTopicMatcher.minQos(message.qos(), subscriptionQos);
        session.sendPublish(message, deliveryQos, false);
    }

    /***
    * 校验握手携带的集群凭据：本节点配置了用户名时要求对端提供一致的用户名与密码，
    * 未配置时放行（保持向后兼容，依赖网络隔离保障集群通道安全）。
    * @author wcdk
    * @param payload 握手负载
    * @return 认证通过返回 true
    ***/
    private boolean authenticatePeer(Map<String, Object> payload) {
        String expectedUsername = clusterUsername();
        if (expectedUsername == null) {
            return true;
        }
        Object username = payload.get("username");
        if (!expectedUsername.equals(username == null ? null : username.toString())) {
            return false;
        }
        Object password = payload.get("password");
        return clusterPassword().equals(password == null ? null : password.toString());
    }

    /***
    * 处理会话状态同步，更新远端会话快照。
    * @author wcdk
    * @param peer 发送事件的连接，用于接管时回传离线队列
    * @param payload 事件负载
    ***/
    private void handleSessionUpsert(MqttClusterPeer peer, Map<String, Object> payload) {
        Object snapshotValue = payload.get("snapshot");
        if (snapshotValue == null) {
            return;
        }
        MqttSession.SessionSnapshot snapshot =
                objectMapper.convertValue(snapshotValue, MqttSession.SessionSnapshot.class);
        if (snapshot == null || snapshot.getClientId() == null) {
            return;
        }
        if (!isTrustedSnapshotOwner(peer, snapshot)) {
            log.warn("会话快照属主与连接身份不一致，已丢弃，连接节点：{}，客户端ID：{}，声明属主：{}",
                    peer.remoteNodeId(), snapshot.getClientId(), snapshot.getOwnerNodeId());
            return;
        }
        // C3：合并归属声明后，先释放本地副本再登记远端快照，避免同名会话双在线
        if (Boolean.TRUE.equals(payload.get("claim"))) {
            // 跳过过期声明：本地会话版本更新说明对端快照已陈旧，不能据此踢掉本地新连接
            if (!claimLocalSession(snapshot.getClientId(), snapshot.getStateVersion(),
                    snapshot.getOwnerNodeId(), peer)) {
                return;
            }
        }
        registry.putRemoteSnapshot(snapshot);
        if (snapshot.isOnline()) {
            // 会话已在属主节点上线，本节点的离线缓冲交由属主节点负责
            registry.clearPendingOffline(snapshot.getClientId());
        }
    }

    /***
    * 处理会话接管时原属主节点转交的离线队列：本地已接入则合并后立即投递，
    * 尚未接入则进入待接入缓冲，等 register 时统一冲刷。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleOfflineTransfer(Map<String, Object> payload) {
        Object clientIdValue = payload.get("clientId");
        if (clientIdValue == null || clientIdValue.toString().isBlank()) {
            return;
        }
        String clientId = clientIdValue.toString();
        List<MqttBrokerMessage> messages = decodeSnapshotMessages(payload.get("messages"));
        if (messages.isEmpty()) {
            return;
        }
        MqttSession local = registry.findByClientId(clientId);
        if (local == null) {
            registry.mergePendingOffline(clientId, messages);
            return;
        }
        local.mergeOfflineMessages(messages);
        if (local.isActive()) {
            // 客户端已连接本节点，转交的离线消息需立即重放
            local.drainOfflineQueue();
        }
        log.debug("已接收会话迁移的离线队列，客户端ID：{}，数量：{}", clientId, messages.size());
    }

    /***
    * 处理批量会话快照同步（兼容测试直接调用，不校验来源）。
    * @author wcdk
    * @param payload 事件负载
    ***/
    void handleSessionBatch(Map<String, Object> payload) {
        handleSessionBatch(null, payload);
    }

    /***
    * 处理批量会话快照同步（新节点加入时的全量状态下发）。
    * @author wcdk
    * @param peer 发送事件的连接
    * @param payload 事件负载
    ***/
    void handleSessionBatch(MqttClusterPeer peer, Map<String, Object> payload) {
        Object value = payload.get("snapshots");
        if (!(value instanceof List<?> items)) {
            return;
        }
        for (Object item : items) {
            try {
                MqttSession.SessionSnapshot snapshot =
                        objectMapper.convertValue(item, MqttSession.SessionSnapshot.class);
                if (snapshot == null || snapshot.getClientId() == null) {
                    continue;
                }
                if (!isTrustedSnapshotOwner(peer, snapshot)) {
                    log.warn("批量会话快照属主与连接身份不一致，已跳过，连接节点：{}，客户端ID：{}，声明属主：{}",
                            peer == null ? null : peer.remoteNodeId(),
                            snapshot.getClientId(), snapshot.getOwnerNodeId());
                    continue;
                }
                if (snapshot.getFragmentCount() > 1) {
                    String key = snapshot.getClientId() + "|" + snapshot.getStateVersion()
                            + "|" + snapshot.getOwnerNodeId();
                    int totalParts = snapshot.getFragmentCount();
                    SnapshotFragments fragments = sessionFragmentBuffer.computeIfAbsent(key,
                            ignored -> new SnapshotFragments(totalParts));
                    MqttSession.SessionSnapshot complete = fragments.add(snapshot);
                    if (complete == null) {
                        continue;
                    }
                    sessionFragmentBuffer.remove(key);
                    snapshot = complete;
                }
                registry.putRemoteSnapshot(snapshot);
                if (snapshot.isOnline()) {
                    registry.clearPendingOffline(snapshot.getClientId());
                }
            } catch (RuntimeException ex) {
                log.warn("批量会话快照解析失败，异常信息：{}", ex.getMessage());
            }
        }
    }

    /***
    * 处理全量同步携带的会话删除墓碑：按版本清除远端快照与离线缓冲，
    * 避免节点离线期间被删除的会话在重连后复活。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleSessionTombstoneBatch(Map<String, Object> payload) {
        Object value = payload.get("tombstones");
        if (!(value instanceof List<?> items)) {
            return;
        }
        for (Object item : items) {
            if (!(item instanceof Map<?, ?> map)) {
                continue;
            }
            Object clientIdValue = map.get("clientId");
            if (clientIdValue == null || clientIdValue.toString().isBlank()) {
                continue;
            }
            Long version = parseVersion(map.get("version"));
            registry.removeRemoteSnapshot(clientIdValue.toString(), version == null ? 0L : version, null);
        }
    }

    /***
    * 释放本地同名会话副本，交由其他节点接管；会话离线时先把离线队列转交给接管节点。
    * 先做版本裁决再关闭本地连接：更旧的迟到声明不得踢掉本地新连接。
    * @author wcdk
    * @param clientId 客户端 ID
    * @param version 声明方携带的会话状态版本，0 表示旧节点无版本声明
    * @param ownerNodeId 声明方节点 ID
    * @param originPeer 发起接管的连接，为空表示旧版 SESSION_CLAIM，无法回传队列
    * @return 本地已让位或本无会话返回 true，忽略过期声明返回 false
    ***/
    private boolean claimLocalSession(String clientId, long version, String ownerNodeId, MqttClusterPeer originPeer) {
        MqttSession local = registry.findByClientId(clientId);
        if (local == null) {
            return true;
        }
        if (!shouldAcceptClaim(local.isActive(), local.stateVersion(), local.ownerNodeId(), version, ownerNodeId)) {
            log.debug("忽略过期的会话归属声明，客户端ID：{}，本地版本：{}，声明版本：{}，本地节点：{}，声明节点：{}",
                    clientId, local.stateVersion(), version, local.ownerNodeId(), ownerNodeId);
            return false;
        }
        // 释放会话会清空其离线队列，先复制一份用于转交
        List<MqttBrokerMessage> offline = local.offlineQueueSnapshot();
        if (local.isActive()) {
            log.info("客户端已接入其他节点，本节点断开本地连接，客户端ID：{}", clientId);
            local.closeConnection();
        }
        if (!offline.isEmpty()) {
            if (originPeer == null || !sendOfflineTransfer(originPeer, clientId, offline)) {
                log.warn("会话接管时离线队列未能转交，客户端ID：{}，消息数：{}", clientId, offline.size());
            } else {
                log.debug("已转交会话离线队列，客户端ID：{}，消息数：{}", clientId, offline.size());
            }
        }
        registry.releaseForClaim(clientId);
        return true;
    }

    /***
    * 归属声明版本裁决：版本高者胜出；版本相同按节点 ID 字典序，较小节点胜出，
    * 保证双节点互发声明时裁定结果稳定、不出现互踢乒乓。
    * 旧节点无版本声明（0）时，仅当本地会话已离线才让位，避免误踢新连接。
    * @author wcdk
    * @param localActive 本地会话是否在线
    * @param localVersion 本地会话状态版本
    * @param localOwner 本地会话属主节点 ID
    * @param remoteVersion 声明方会话状态版本
    * @param remoteOwner 声明方节点 ID
    * @return 本地应让位返回 true
    ***/
    static boolean shouldAcceptClaim(boolean localActive, long localVersion, String localOwner,
                                     long remoteVersion, String remoteOwner) {
        if (remoteVersion <= 0) {
            return !localActive;
        }
        if (localVersion > remoteVersion) {
            return false;
        }
        if (localVersion < remoteVersion) {
            return true;
        }
        if (remoteOwner == null || remoteOwner.isBlank()) {
            // 版本相同但声明方未给出节点 ID，无法裁决，保守忽略
            return false;
        }
        String localNode = localOwner == null ? "" : localOwner;
        return remoteOwner.compareTo(localNode) < 0;
    }

    /***
    * 把原属主节点的离线队列转交给接管节点。
    * @author wcdk
    * @param peer 接管节点连接
    * @param clientId 客户端 ID
    * @param messages 离线消息
    * @return 事件已被对等连接接受返回 true
    ***/
    private boolean sendOfflineTransfer(MqttClusterPeer peer, String clientId, List<MqttBrokerMessage> messages) {
        if (peer == null || peer.isClosed()) {
            return false;
        }
        List<Map<String, Object>> items = new ArrayList<>(messages.size());
        for (MqttBrokerMessage message : messages) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("messageId", message.messageId());
            item.put("topic", message.topic());
            item.put("payload", Base64.getEncoder().encodeToString(message.payload()));
            item.put("qos", message.qos());
            item.put("retained", message.retained());
            items.add(item);
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("clientId", clientId);
        payload.put("messages", items);
        return peer.send(ClusterEventType.SESSION_OFFLINE_TRANSFER, payload);
    }

    /***
    * 解码迁移事件中的离线消息列表，字段与 SessionSnapshot.SnapshotMessage 保持一致。
    * @author wcdk
    * @param value 事件中的消息列表
    * @return 解码后的消息，非法条目被忽略
    ***/
    private List<MqttBrokerMessage> decodeSnapshotMessages(Object value) {
        List<MqttBrokerMessage> messages = new ArrayList<>();
        if (!(value instanceof List<?> items)) {
            return messages;
        }
        for (Object item : items) {
            if (!(item instanceof Map<?, ?> map)) {
                continue;
            }
            Object topicValue = map.get("topic");
            if (topicValue == null || topicValue.toString().isBlank()) {
                continue;
            }
            byte[] body;
            Object payloadValue = map.get("payload");
            try {
                body = payloadValue == null || payloadValue.toString().isBlank()
                        ? new byte[0]
                        : Base64.getDecoder().decode(payloadValue.toString());
            } catch (IllegalArgumentException ex) {
                log.warn("会话迁移离线消息负载解码失败，主题：{}，异常信息：{}", topicValue, ex.getMessage());
                continue;
            }
            int qos = map.get("qos") instanceof Number number ? number.intValue() : 1;
            boolean retained = Boolean.TRUE.equals(map.get("retained"));
            Object messageId = map.get("messageId");
            messages.add(new MqttBrokerMessage(messageId == null ? null : messageId.toString(),
                    topicValue.toString(), body, qos, retained));
        }
        return messages;
    }

    /***
    * 处理会话归属声明：同一客户端已接入其他节点，本节点释放本地会话副本，
    * 避免残留的持久会话继续缓冲离线消息，导致客户端下次接入时重复投递。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleSessionClaim(Map<String, Object> payload) {
        Object clientIdValue = payload.get("clientId");
        if (clientIdValue == null) {
            return;
        }
        String clientId = clientIdValue.toString();
        Long version = parseVersion(payload.get("stateVersion"));
        Object ownerValue = payload.get("ownerNodeId");
        String ownerNodeId = ownerValue == null ? null : ownerValue.toString();
        // 旧版节点不带版本与属主：仅当本地会话已离线时才让位，避免误踢新连接
        if (claimLocalSession(clientId, version == null ? 0L : version, ownerNodeId, null)) {
            log.debug("已释放本地会话副本，交由属主节点维护，客户端ID：{}", clientId);
        }
    }

    /***
    * 处理会话清理通知，删除远端快照与离线缓冲。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleSessionRemove(Map<String, Object> payload) {
        Object clientIdValue = payload.get("clientId");
        if (clientIdValue == null) {
            return;
        }
        Long version = parseVersion(payload.get("version"));
        Object ownerNodeId = payload.get("ownerNodeId");
        registry.removeRemoteSnapshot(clientIdValue.toString(),
                version == null ? 0L : version,
                ownerNodeId == null ? null : ownerNodeId.toString());
    }

    /***
    * 处理管理端强制下线指令。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleKick(Map<String, Object> payload) {
        Object clientIdValue = payload.get("clientId");
        if (clientIdValue == null) {
            return;
        }
        MqttSession local = registry.findByClientId(clientIdValue.toString());
        if (local != null) {
            log.info("收到集群下线指令，断开客户端，客户端ID：{}", clientIdValue);
            local.closeConnection();
        }
    }

    /***
    * 合并对等节点同步来的保留消息。
    * @author wcdk
    * @param payload 事件负载
    ***/
    private void handleRetainedSync(Map<String, Object> payload) {
        Object messagesValue = payload.get("messages");
        if (!(messagesValue instanceof List<?> items)) {
            return;
        }
        List<MqttRetainedStore.RetainedEntry> merged = new ArrayList<>();
        for (Object item : items) {
            Map<String, Object> map = objectMapper.convertValue(item,
                    new TypeReference<LinkedHashMap<String, Object>>() {
                    });
            MqttBrokerMessage message = decodeMessage(map);
            if (message == null) {
                continue;
            }
            Long version = parseVersion(map.get("retainedVersion"));
            merged.add(new MqttRetainedStore.RetainedEntry(message, version == null ? 0L : version));
        }
        registry.retainedStore().merge(merged);
    }

    /***
    * 转发发布消息：保留消息向全部在线对等节点复制，普通消息按远端订阅索引定向转发。
    * 保留消息必须让无订阅者的节点也持有副本，否则只能等待对等连接重连后的全量同步补齐。
    * @author wcdk
    * @param message 消息
    ***/
    public void broadcastPublish(MqttBrokerMessage message) {
        if (!running || message == null) {
            return;
        }
        // 负载构造（Base64）延迟到编码线程，多个对等节点共享同一份结果
        Supplier<Map<String, Object>> payload = new LazyPayloadSupplier(() -> messagePayload(message));
        if (message.retained()) {
            // 保留消息（含空负载删除墓碑）全量广播，保证每个节点都能独立响应后续订阅
            retainedBroadcastCount.incrementAndGet();
            for (Map.Entry<String, MqttClusterPeer> entry : peers.entrySet()) {
                MqttClusterPeer peer = entry.getValue();
                if (peer == null) {
                    bufferPendingPublish(entry.getKey(), message);
                    continue;
                }
                // 与 registerPeer 共用监视器；闸门关闭期间先入缓冲，等补发完成后再发送
                synchronized (peer) {
                    if (peer.isPublishGateClosed() || peer.isClosed()
                            || !peer.send(ClusterEventType.PUBLISH, payload)) {
                        // 节点断开、闸门未开或出站队列已满：暂存到该节点缓冲，重连后补发，避免消息静默丢失
                        bufferPendingPublish(entry.getKey(), message);
                    }
                }
            }
            return;
        }
        Set<String> targetNodes = registry.remoteTargetNodes(message.topic());
        if (targetNodes.isEmpty()) {
            return;
        }
        directedBroadcastCount.incrementAndGet();
        for (String targetNodeId : targetNodes) {
            MqttClusterPeer peer = peers.get(targetNodeId);
            if (peer == null) {
                bufferPendingPublish(targetNodeId, message);
                continue;
            }
            // 与 registerPeer 共用监视器；闸门关闭期间先入缓冲，等补发完成后再发送
            synchronized (peer) {
                if (peer.isPublishGateClosed() || peer.isClosed()
                        || !peer.send(ClusterEventType.PUBLISH, payload)) {
                    // 节点断开、闸门未开或出站队列已满：暂存到该节点缓冲，重连后补发，避免消息静默丢失
                    bufferPendingPublish(targetNodeId, message);
                }
            }
        }
    }

    /***
    * 保留消息全量广播累计次数。
    * @author wcdk
    * @return 广播次数
    ***/
    public long retainedBroadcastCount() {
        return retainedBroadcastCount.get();
    }

    /***
    * 普通消息定向转发累计次数。
    * @author wcdk
    * @return 转发次数
    ***/
    public long directedBroadcastCount() {
        return directedBroadcastCount.get();
    }

    /***
    * 超帧回调：计数并告警，异常继续上抛由管道关闭连接，避免静默断链。
    * @author wcdk
    ***/
    void onOversizedFrame() {
        long count = oversizedFrames.incrementAndGet();
        if (count == 1 || count % 100 == 0) {
            log.warn("集群收到超过单帧上限的数据，连接将被断开，累计超帧数：{}", count);
        }
    }

    /***
    * 累计超帧断开次数，供控制台观测。
    * @author wcdk
    * @return 超帧次数
    ***/
    public long oversizedFrameCount() {
        return oversizedFrames.get();
    }

    /***
    * 累计解析失败的集群帧数，供控制台观测。
    * @author wcdk
    * @return 非法帧总数
    ***/
    public long malformedFrameCount() {
        return malformedFrames.get();
    }

    /***
    * 暂存节点不可达期间的跨节点发布，按条数与字节双上限裁剪，超限时丢弃最旧消息并累计告警。
    * @author wcdk
    * @param nodeId 目标节点 ID
    * @param message 发布消息
    ***/
    void bufferPendingPublish(String nodeId, MqttBrokerMessage message) {
        if (nodeId == null || message == null) {
            return;
        }
        MqttProperties.Cluster cluster = properties.getCluster();
        PendingPublishQueue queue = pendingPeerPublishes.computeIfAbsent(nodeId,
                key -> new PendingPublishQueue(cluster.getPendingPublishMaxMessages(),
                        cluster.getPendingPublishMaxBytes()));
        int droppedNow = queue.offer(message);
        for (int i = 0; i < droppedNow; i++) {
            long dropped = droppedClusterPublishes.incrementAndGet();
            if (dropped == 1 || dropped % 1000 == 0) {
                log.warn("跨节点发布缓冲已满，丢弃最旧消息，目标节点：{}，累计丢弃：{}，缓冲条数：{}，缓冲字节：{}",
                        nodeId, dropped, queue.size(), queue.bytes());
            }
        }
    }

    /***
    * 节点重连后补发断连期间积压的跨节点发布；补发失败时保留剩余消息等待下次重连。
    * @author wcdk
    * @param peer 已登记的对等连接
    ***/
    private void flushPendingPublishes(MqttClusterPeer peer) {
        String nodeId = peer.remoteNodeId();
        if (nodeId == null) {
            return;
        }
        int sent = 0;
        // 与 broadcastPublish 共用 peer 监视器：补发入队期间实时发布被挡住，
        // 全部积压消息入队后才打开闸门，保证「补发 → 实时」的全局顺序
        synchronized (peer) {
            if (peer.isClosed()) {
                return;
            }
            PendingPublishQueue queue = pendingPeerPublishes.get(nodeId);
            if (queue != null) {
                synchronized (queue) {
                    while (!peer.isClosed()) {
                        MqttBrokerMessage message = queue.peekFirst();
                        if (message == null) {
                            break;
                        }
                        if (!peer.send(ClusterEventType.PUBLISH,
                                new LazyPayloadSupplier(() -> messagePayload(message)))) {
                            break;
                        }
                        queue.pollFirst();
                        sent++;
                    }
                    if (queue.isEmpty()) {
                        pendingPeerPublishes.remove(nodeId, queue);
                    }
                }
            }
            // 补发（含空队列）完成后再放行实时发布，实时消息必然追加在补发之后
            peer.openPublishGate();
        }
        if (sent > 0) {
            log.info("已补发节点断连期间积压的跨节点消息，节点ID：{}，数量：{}", nodeId, sent);
        }
    }

    /***
    * 当前各节点待补发的跨节点消息总数，供控制台观测。
    * @author wcdk
    * @return 待补发消息数
    ***/
    public int pendingPeerPublishCount() {
        int total = 0;
        for (PendingPublishQueue queue : pendingPeerPublishes.values()) {
            total += queue.size();
        }
        return total;
    }

    /***
    * 当前各节点待补发的跨节点消息估算字节数，供控制台观测内存压力。
    * @author wcdk
    * @return 待补发消息估算字节数
    ***/
    public long pendingPeerPublishBytes() {
        long total = 0;
        for (PendingPublishQueue queue : pendingPeerPublishes.values()) {
            total += queue.bytes();
        }
        return total;
    }

    /***
    * 累计因缓冲满丢弃的跨节点消息数，供控制台观测。
    * @author wcdk
    * @return 丢弃消息数
    ***/
    public long droppedClusterPublishCount() {
        return droppedClusterPublishes.get();
    }

    /***
    * 将消息点对点转发到持有目标客户端的节点。
    * @author wcdk
    * @param clientId 目标客户端 ID
    * @param message 消息
    * @return 转发成功返回 true
    ***/
    public boolean forwardToClient(String clientId, MqttBrokerMessage message) {
        if (!running || clientId == null || message == null) {
            return false;
        }
        MqttSession.SessionSnapshot snapshot = registry.remoteSnapshots().get(clientId);
        String ownerNodeId = snapshot == null ? null : snapshot.getOwnerNodeId();
        Supplier<Map<String, Object>> payload = new LazyPayloadSupplier(() -> {
            Map<String, Object> value = new LinkedHashMap<>(messagePayload(message));
            value.put("targetClientId", clientId);
            return value;
        });
        if (ownerNodeId != null) {
            MqttClusterPeer owner = peers.get(ownerNodeId);
            if (owner != null && !owner.isClosed()) {
                if (owner.send(ClusterEventType.PUBLISH, payload)) {
                    return true;
                }
                log.warn("跨节点点对点转发失败，目标客户端：{}，属主节点：{}", clientId, ownerNodeId);
            }
            return false;
        }
        // 属主未知时广播给所有节点，由持有该客户端的节点消费
        boolean sent = false;
        for (MqttClusterPeer peer : peers.values()) {
            sent = peer.send(ClusterEventType.PUBLISH, payload) || sent;
        }
        return sent;
    }

    /***
    * 强制下线客户端，本节点持有则直接断开，否则经集群转发。
    * @author wcdk
    * @param clientId 客户端 ID
    * @return 已处理返回 true
    ***/
    public boolean kickClient(String clientId) {
        MqttSession local = registry.findByClientId(clientId);
        if (local != null) {
            local.closeConnection();
            return true;
        }
        if (!running) {
            return false;
        }
        MqttSession.SessionSnapshot snapshot = registry.remoteSnapshots().get(clientId);
        String ownerNodeId = snapshot == null ? null : snapshot.getOwnerNodeId();
        if (ownerNodeId != null) {
            MqttClusterPeer owner = peers.get(ownerNodeId);
            if (owner != null) {
                return owner.send(ClusterEventType.KICK, Map.of("clientId", clientId));
            }
            return false;
        }
        boolean sent = false;
        for (MqttClusterPeer peer : peers.values()) {
            sent = peer.send(ClusterEventType.KICK, Map.of("clientId", clientId)) || sent;
        }
        return sent;
    }

    /***
    * 会话状态变更通知：上线时把归属声明（claim）、离线缓冲清理与状态快照合并为单条
    * SESSION_UPSERT 事件，接收方在登记快照前先释放同名本地副本。
    * 相比原先 CLAIM + OFFLINE_CLEAR + UPSERT 三条事件，连接风暴下的集群事件量降低约 2/3。
    * @author wcdk
    * @param session 发生变更的会话
    ***/
    @Override
    public void onSessionChanged(MqttSession session) {
        if (!running) {
            return;
        }
        boolean active = session.isActive();
        // 会话快照构造在编码线程执行，避免订阅列表/离线队列序列化阻塞 MQTT 事件循环
        Supplier<Map<String, Object>> payload = new LazyPayloadSupplier(() -> {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("snapshot", session.snapshot());
            if (active) {
                // claim=true 让对端先释放同名本地会话再登记远端快照；
                // 上线快照本身已携带 isOnline，对端据此清理离线缓冲，无需单独的 OFFLINE_CLEAR
                value.put("claim", Boolean.TRUE);
            }
            return value;
        });
        for (MqttClusterPeer peer : peers.values()) {
            peer.send(ClusterEventType.SESSION_UPSERT, payload);
        }
    }

    @Override
    public void onSessionRemoved(MqttSession session) {
        if (!running) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("clientId", session.clientId());
        // 携带删除版本，接收方据此丢弃迟到的旧快照
        payload.put("version", session.stateVersion());
        if (session.ownerNodeId() != null) {
            payload.put("ownerNodeId", session.ownerNodeId());
        }
        for (MqttClusterPeer peer : peers.values()) {
            peer.send(ClusterEventType.SESSION_REMOVE, payload);
        }
    }

    /***
    * 周期扫描配置中的对等地址，未被覆盖时重新拨号。
    * @author wcdk
    ***/
    private void redialSweep() {
        if (!running) {
            return;
        }
        // 清理超时未收齐的快照分片，避免半途断连后长期占用内存
        sessionFragmentBuffer.values().removeIf(fragments -> fragments.stale(System.currentTimeMillis()));
        int prunedStates = pruneStaleNodeStates(Instant.now());
        if (prunedStates > 0) {
            log.info("已清理超时离线节点状态，数量：{}，TTL小时：{}",
                    prunedStates, properties.getCluster().getNodeStateTtlHours());
        }
        List<String> configuredPeers = properties.getCluster().getPeers();
        if (configuredPeers == null) {
            return;
        }
        for (String address : configuredPeers) {
            if (address == null || address.isBlank()) {
                continue;
            }
            String normalized = address.trim();
            if (selfAddresses.contains(normalized) || isSelfAddress(normalized)) {
                continue;
            }
            if (isCovered(normalized)) {
                continue;
            }
            dial(normalized);
        }
    }

    /***
    * 判断指定对等地址是否已有活动连接覆盖。
    * @author wcdk
    * @param address 对等地址 host:port
    * @return 已覆盖返回 true
    ***/
    private boolean isCovered(String address) {
        for (MqttClusterPeer peer : peers.values()) {
            if (peer.isClosed()) {
                continue;
            }
            if (peer.isDialed() && address.equals(peer.targetAddress())) {
                return true;
            }
            if (address.equals(peer.advertisedAddress())) {
                return true;
            }
        }
        return false;
    }

    /***
    * 判断指定对等地址是否指向本节点自身：公布地址一致，或端口为本节点集群端口
    * 且主机为回环地址、绑定地址或公布主机（同机不同端口的对等节点不算自身）。
    * @author wcdk
    * @param address 对等地址 host:port
    * @return 属于本节点返回 true
    ***/
    private boolean isSelfAddress(String address) {
        if (address.equals(advertisedAddress)) {
            return true;
        }
        int separator = address.lastIndexOf(':');
        if (separator <= 0 || separator == address.length() - 1) {
            return false;
        }
        String host = address.substring(0, separator);
        int port;
        try {
            port = Integer.parseInt(address.substring(separator + 1));
        } catch (NumberFormatException ex) {
            return false;
        }
        if (port != properties.getCluster().getBindPort()) {
            return false;
        }
        return isLoopbackHost(host)
                || host.equals(properties.getCluster().getBindHost())
                || host.equals(properties.getCluster().getAdvertiseHost());
    }

    private boolean isLoopbackHost(String host) {
        return "127.0.0.1".equals(host) || "localhost".equalsIgnoreCase(host) || "::1".equals(host);
    }

    /***
    * 集群单帧长度上限：按消息负载上限放宽，容纳 Base64 编码后的集群事件。
    * @author wcdk
    * @return 帧长上限
    ***/
    int clusterMaxFrameLength() {
        return ClusterFraming.resolveMaxFrameLength(properties);
    }

    /***
    * 主动拨号连接对等节点，失败仅告警等待下一轮。
    * @author wcdk
    * @param address 对等地址 host:port
    ***/
    private void dial(String address) {
        int separator = address.lastIndexOf(':');
        if (separator <= 0 || separator == address.length() - 1) {
            log.warn("对等节点地址格式非法，应为 host:port，当前值：{}", address);
            return;
        }
        String host = address.substring(0, separator);
        int port;
        try {
            port = Integer.parseInt(address.substring(separator + 1));
        } catch (NumberFormatException ex) {
            log.warn("对等节点端口格式非法，当前值：{}", address);
            return;
        }
        if (isSelfAddress(address)) {
            selfAddresses.add(address);
            return;
        }
        long now = System.currentTimeMillis();
        DialBackoff backoff = dialBackoffs.get(address);
        if (backoff != null && now < backoff.nextAttemptAt()) {
            return;
        }
        try {
            TcpClient client = TcpClient.create()
                    .host(host)
                    .port(port)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 3000)
                    // 拨号侧同样需要行分帧：asString 只保证按网络读事件切分，不保证一行一帧，
                    // 缺少解码器时大帧或拆包会被截断，导致集群事件静默丢失
                    .doOnChannelInit((connection, channel, remoteAddress) ->
                            ClusterFraming.addLineDecoder(channel, clusterMaxFrameLength(), this::onOversizedFrame));
            SslContext clientSsl = clusterClientSslContext;
            if (clientSsl != null) {
                client = client.secure(spec -> spec.sslContext(clientSsl));
            }
            // 异步拨号：connectNow 会阻塞扫描线程，连接超时期间无法处理其它对等节点
            client.handle((inbound, outbound) -> wire(inbound, outbound, true, address))
                    .connect()
                    .subscribe(connection -> {
                        dialBackoffs.remove(address);
                        log.info("已发起集群拨号，目标地址：{}", address);
                    }, error -> recordDialFailure(address, error));
        } catch (RuntimeException ex) {
            recordDialFailure(address, ex);
        }
    }

    /***
    * 记录拨号失败并按指数退避推迟下一次尝试，避免不可达节点每轮扫描都重连。
    * @author wcdk
    * @param address 对等地址
    * @param error 失败原因
    ***/
    private void recordDialFailure(String address, Throwable error) {
        int attempts = dialBackoffs.compute(address, (key, previous) -> {
            int next = previous == null ? 1 : previous.attempts() + 1;
            long base = Math.max(200L, properties.getCluster().getReconnectDelayMillis());
            long delay = Math.min(60_000L, base << Math.min(next, 6));
            return new DialBackoff(next, System.currentTimeMillis() + delay);
        }).attempts();
        log.debug("集群拨号失败，目标地址：{}，第 {} 次，异常信息：{}",
                address, attempts, error.getMessage());
    }

    /***
    * 拨号退避状态：累计失败次数与下一次允许拨号的时间戳。
    * @author wcdk
    ***/
    private record DialBackoff(int attempts, long nextAttemptAt) {
    }

    /***
    * 编码消息为集群传输负载，负载使用 Base64。
    * @author wcdk
    * @param message 消息
    * @return 负载 Map
    ***/
    private Map<String, Object> messagePayload(MqttBrokerMessage message) {
        // 保留消息携带本地已分配的版本，接收方按版本合并而不是按到达顺序覆盖
        long retainedVersion = message.retained() ? registry.retainedStore().versionOf(message.topic()) : 0L;
        return messagePayload(message, retainedVersion);
    }

    /***
    * 构造消息事件负载，保留消息附带对账版本。
    * @author wcdk
    * @param message 消息
    * @param retainedVersion 保留消息版本，非正数表示不携带
    * @return 负载 Map
    ***/
    private Map<String, Object> messagePayload(MqttBrokerMessage message, long retainedVersion) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("messageId", message.messageId());
        payload.put("topic", message.topic());
        payload.put("payload", Base64.getEncoder().encodeToString(message.payload()));
        payload.put("qos", message.qos());
        payload.put("retained", message.retained());
        if (retainedVersion > 0) {
            payload.put("retainedVersion", retainedVersion);
        }
        return payload;
    }

    /***
    * 延迟构造并缓存事件负载：多个对等连接共享同一份 Base64 结果，
    * 实际构造发生在编码线程，不占用调用方的事件循环。
    * @author wcdk
    ***/
    private static final class LazyPayloadSupplier implements Supplier<Map<String, Object>> {

        private final Supplier<Map<String, Object>> delegate;
        private volatile Map<String, Object> value;

        private LazyPayloadSupplier(Supplier<Map<String, Object>> delegate) {
            this.delegate = delegate;
        }

        @Override
        public Map<String, Object> get() {
            Map<String, Object> current = value;
            if (current == null) {
                synchronized (this) {
                    current = value;
                    if (current == null) {
                        current = delegate.get();
                        value = current;
                    }
                }
            }
            return current;
        }
    }

    private MqttBrokerMessage decodeMessage(Map<String, Object> payload) {
        if (payload == null) {
            return null;
        }
        Object topicValue = payload.get("topic");
        if (topicValue == null || topicValue.toString().isBlank()) {
            return null;
        }
        byte[] body;
        Object payloadValue = payload.get("payload");
        if (payloadValue == null || payloadValue.toString().isBlank()) {
            body = new byte[0];
        } else {
            try {
                body = Base64.getDecoder().decode(payloadValue.toString());
            } catch (IllegalArgumentException ex) {
                log.warn("集群消息负载解码失败，主题：{}，异常信息：{}", topicValue, ex.getMessage());
                return null;
            }
        }
        String messageId = payload.get("messageId") == null ? null : payload.get("messageId").toString();
        int qos = payload.get("qos") == null ? 0 : ((Number) payload.get("qos")).intValue();
        boolean retained = Boolean.TRUE.equals(payload.get("retained"));
        return new MqttBrokerMessage(messageId, topicValue.toString(), body, qos, retained);
    }

    /***
    * 解析或生成本节点 ID。
    * @author wcdk
    ***/
    private void resolveNodeId() {
        String configured = properties.getCluster().getNodeId();
        if (configured != null && !configured.isBlank()) {
            this.nodeId = configured.trim();
            // 回写规范化后的 ID，确保 Broker 与 Cluster 读取到同一份值
            properties.getCluster().setNodeId(this.nodeId);
            return;
        }
        String generated = "node-" + java.util.UUID.randomUUID().toString().substring(0, 8);
        properties.getCluster().setNodeId(generated);
        this.nodeId = generated;
        if (properties.getCluster().isEnabled()) {
            log.warn("集群已启用但未配置 node-id，已自动生成节点 ID：{}；"
                    + "自动生成的 ID 重启后会变化，生产环境请显式配置", generated);
        } else {
            log.info("未配置 node-id，已自动生成节点 ID：{}", generated);
        }
    }

    /***
    * 推断本节点对外公布的地址。
    * @author wcdk
    ***/
    private void resolveAdvertisedAddress() {
        String configured = properties.getCluster().getAdvertiseHost();
        String host = configured;
        if (host == null || host.isBlank()) {
            String bindHost = properties.getCluster().getBindHost();
            if (bindHost != null && !"0.0.0.0".equals(bindHost) && !"::".equals(bindHost)) {
                host = bindHost;
            } else {
                try {
                    host = InetAddress.getLocalHost().getHostAddress();
                } catch (Exception ex) {
                    host = "127.0.0.1";
                }
            }
            if (configured == null || configured.isBlank()) {
                log.info("未配置 advertise-host，已推断集群公布地址：{}（多节点部署建议显式配置）", host);
            }
        }
        this.advertisedAddress = host + ":" + properties.getCluster().getBindPort();
    }

    /***
    * 会话快照分片装配器：收齐全部分片后按序号合并消息列表再写入注册表。
    * @author wcdk
    ***/
    private static final class SnapshotFragments {
        private static final long TTL_MILLIS = 5 * 60 * 1000L;
        private final int total;
        private final Map<Integer, MqttSession.SessionSnapshot> parts = new ConcurrentHashMap<>();
        private volatile long updatedAt = System.currentTimeMillis();

        SnapshotFragments(int total) {
            this.total = total;
        }

        MqttSession.SessionSnapshot add(MqttSession.SessionSnapshot fragment) {
            updatedAt = System.currentTimeMillis();
            parts.put(fragment.getFragmentIndex(), fragment);
            return parts.size() >= total ? merge() : null;
        }

        boolean stale(long now) {
            return now - updatedAt > TTL_MILLIS;
        }

        private MqttSession.SessionSnapshot merge() {
            MqttSession.SessionSnapshot result = parts.get(0);
            if (result == null) {
                return null;
            }
            for (int i = 1; i < total; i++) {
                MqttSession.SessionSnapshot next = parts.get(i);
                if (next == null) {
                    return null;
                }
                if (result.getSubscriptions().isEmpty() && !next.getSubscriptions().isEmpty()) {
                    result.setSubscriptions(next.getSubscriptions());
                }
                if (result.getPublishedTopics().isEmpty() && !next.getPublishedTopics().isEmpty()) {
                    result.setPublishedTopics(next.getPublishedTopics());
                }
                result.getOutboundPending().addAll(next.getOutboundPending());
                result.getInboundQos2().addAll(next.getInboundQos2());
                result.getOfflineQueue().addAll(next.getOfflineQueue());
                result.setStateVersion(Math.max(result.getStateVersion(), next.getStateVersion()));
            }
            result.setFragmentCount(1);
            result.setFragmentIndex(0);
            return result;
        }
    }
}
