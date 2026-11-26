package com.wcdk.mqtt.cluster;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.Unpooled;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Sinks;
import reactor.netty.Connection;
import reactor.util.concurrent.Queues;

/***
* 集群对等连接封装，持有该连接的出站汇聚点并负责报文编码写出。
* @author wcdk
***/
public class MqttClusterPeer {

    private static final Logger log = LoggerFactory.getLogger(MqttClusterPeer.class);

    /** 集群通道出站缓冲上限（帧数），防止对端节点消费过慢导致内存膨胀 */
    private static final int OUTBOUND_BUFFER_LIMIT = 8192;
    /** 单个滑动窗口内允许的非法帧数，超过即断开连接 */
    static final int MALFORMED_FRAME_LIMIT = 10;
    /** 非法帧滑动窗口毫秒数 */
    static final long MALFORMED_FRAME_WINDOW_MILLIS = 60_000L;

    private final Connection connection;
    private final MqttClusterManager manager;
    private final ObjectMapper objectMapper;
    private volatile int remoteFrameLimit = 1024 * 1024;
    private final String localNodeId;
    /** 本节点主动拨号建立返回 true，被动接受返回 false */
    @Getter
    private final boolean dialed;
    /** 拨号目标地址 host:port，接受连接时为空 */
    private final String targetAddress;
    /** 出站汇聚点：有界缓冲，写满时断开该对等连接 */
    private final Sinks.Many<io.netty.buffer.ByteBuf> outboundSink =
            Sinks.many().unicast().onBackpressureBuffer(Queues.<io.netty.buffer.ByteBuf>get(OUTBOUND_BUFFER_LIMIT).get());
    /**
     * 出站有序队列：JSON/Base64 编码在线程池执行，队列保证同一连接的发送顺序，
     * 避免编码工作占用 Reactor 事件循环。
     */
    private final SerialTaskQueue outboundQueue;

    /** 远端节点 ID，收到 HELLO 后填充 */
    private volatile String remoteNodeId;
    /** 远端公布的连接地址 host:port，收到 HELLO 后填充 */
    private volatile String advertisedAddress;
    /** 最后一次收到远端报文的时间 */
    private volatile long lastSeenMillis = System.currentTimeMillis();
    /** 是否已通过集群握手认证，认证前除握手报文外的事件一律拒绝 */
    @Getter
    private volatile boolean authenticated;
    /** 是否已收到过 HELLO */
    private volatile boolean helloReceived;
    /** 是否已收到过 HELLO_ACK */
    private volatile boolean helloAckReceived;
    /** 是否已关闭 */
    @Getter
    private volatile boolean closed;
    /**
     * 发布闸门：连接登记后到积压补发完成前关闭，期间实时发布进入节点级缓冲，
     * 保证补发消息先于重连后的实时消息写出，避免乱序。
     */
    private volatile boolean publishGateClosed;
    /** 关闭标志，保证 close 与 markClosed 并发时只执行一次资源释放 */
    private final java.util.concurrent.atomic.AtomicBoolean closing =
            new java.util.concurrent.atomic.AtomicBoolean();
    /**
     * 出站写入串行化锁：unicast Sink 不保证多生产者线程安全，
     * 心跳、发布、会话同步、管理指令可能来自不同执行体，必须单写者化。
     */
    private final Object sendLock = new Object();
    /** 非法帧滑动窗口起始时刻 */
    private long malformedWindowStart = System.currentTimeMillis();
    /** 当前窗口内非法帧计数 */
    private int malformedFrames;

    MqttClusterPeer(Connection connection,
                    MqttClusterManager manager,
                    ObjectMapper objectMapper,
                    String localNodeId,
                    boolean dialed,
                    String targetAddress,
                    Executor outboundExecutor,
                    int queueCapacity) {
        this.connection = connection;
        this.manager = manager;
        this.objectMapper = objectMapper;
        this.localNodeId = localNodeId;
        this.dialed = dialed;
        this.targetAddress = targetAddress;
        this.outboundQueue = new SerialTaskQueue(outboundExecutor, queueCapacity,
                "peer-out-" + System.identityHashCode(this));
    }

    public String targetAddress() {
        return targetAddress;
    }

    public String remoteNodeId() {
        return remoteNodeId;
    }

    public String advertisedAddress() {
        return advertisedAddress;
    }

    /***
    * 关闭发布闸门：握手登记后到补发完成前，实时发布先进入节点缓冲。
    * @author wcdk
    ***/
    void closePublishGate() {
        this.publishGateClosed = true;
    }

    /***
    * 打开发布闸门：积压消息已全部入队，后续实时发布可直接追加到队尾。
    * @author wcdk
    ***/
    void openPublishGate() {
        this.publishGateClosed = false;
    }

    /***
    * 发布闸门是否关闭。
    * @author wcdk
    * @return 关闭返回 true
    ***/
    boolean isPublishGateClosed() {
        return publishGateClosed;
    }

    /***
    * 记录一次非法帧，滑动窗口内超过阈值返回 true 表示应断开连接。
    * @author wcdk
    * @return 超过阈值返回 true
    ***/
    synchronized boolean recordMalformedFrame() {
        long now = System.currentTimeMillis();
        if (now - malformedWindowStart > MALFORMED_FRAME_WINDOW_MILLIS) {
            malformedWindowStart = now;
            malformedFrames = 0;
        }
        return ++malformedFrames >= MALFORMED_FRAME_LIMIT;
    }

    public long lastSeenMillis() {
        return lastSeenMillis;
    }

    /***
    * 刷新最后活跃时间。
    * @author wcdk
    ***/
    void touch() {
        this.lastSeenMillis = System.currentTimeMillis();
    }

    void setRemoteIdentity(String remoteNodeId, String advertisedAddress) {
        this.remoteNodeId = remoteNodeId;
        this.advertisedAddress = advertisedAddress;
    }

    /***
    * 标记本连接已通过握手认证；认证前除握手报文外的事件一律拒绝。
    * @author wcdk
    ***/
    void markAuthenticated() {
        this.authenticated = true;
    }

    /***
    * 记录一次握手报文，HELLO 与 HELLO_ACK 各自只允许出现一次，
    * 用于拒绝重复握手与认证后的伪造握手。
    * @author wcdk
    * @param type 握手事件类型
    * @return 首次出现返回 true，重复出现返回 false
    ***/
    boolean markHandshakeSeen(ClusterEventType type) {
        if (type == ClusterEventType.HELLO) {
            if (helloReceived) {
                return false;
            }
            helloReceived = true;
            return true;
        }
        if (helloAckReceived) {
            return false;
        }
        helloAckReceived = true;
        return true;
    }

    Sinks.Many<io.netty.buffer.ByteBuf> outboundSink() {
        return outboundSink;
    }

    Connection connection() {
        return connection;
    }

    /***
    * 发送一条集群事件，编码为一行 JSON 字节。
    * 事件先进入连接级有序队列，由共享线程池完成 JSON/Base64 编码后写出，
    * 因此返回 true 仅表示“已接受发送”，不表示对端已收到。
    * @author wcdk
    * @param type 事件类型
    * @param payload 事件负载
    * @return 入队成功返回 true
    ***/
    public boolean send(ClusterEventType type, Map<String, Object> payload) {
        return send(type, () -> payload);
    }

    /***
    * 发送一条集群事件，负载延迟到编码线程构造，避免 Base64/快照序列化占用调用线程。
    * @author wcdk
    * @param type 事件类型
    * @param payloadSupplier 负载构造器，执行时不得返回 null
    * @return 入队成功返回 true
    ***/
    public boolean send(ClusterEventType type, Supplier<Map<String, Object>> payloadSupplier) {
        if (closed || type == null || payloadSupplier == null) {
            return false;
        }
        return submitOrdered(() -> encodeAndEmit(type, payloadSupplier));
    }

    /***
    * 提交一个与本连接发送共用 FIFO 的有序任务，用于把握手后的全量同步与积压补发
    * 纳入同一顺序域，避免二者与实时事件交错导致乱序。
    * 队列在排空时允许重入提交：任务内部再次调用 {@code send} 时只会追加到队尾，
    * 因此状态同步内部分批发送不会死锁。
    * @author wcdk
    * @param task 待执行任务
    * @return 入队成功返回 true
    ***/
    public boolean submitOrdered(Runnable task) {
        if (closed || task == null) {
            return false;
        }
        boolean accepted = outboundQueue.submit(task);
        if (!accepted && !closed) {
            log.warn("集群出站队列已满，断开对等连接，远端节点：{}，队列任务数：{}",
                    remoteNodeId, outboundQueue.size());
            close();
        }
        return accepted;
    }

    /***
    * 在线程池中构造事件负载并编码为单行 JSON。
    * @author wcdk
    * @param type 事件类型
    * @param payloadSupplier 负载构造器
    ***/
    private void encodeAndEmit(ClusterEventType type, Supplier<Map<String, Object>> payloadSupplier) {
        if (closed) {
            return;
        }
        Map<String, Object> payload;
        try {
            payload = payloadSupplier.get();
        } catch (RuntimeException ex) {
            log.warn("集群事件负载构造失败，事件类型：{}，异常信息：{}", type, ex.getMessage());
            return;
        }
        ClusterEvent event = new ClusterEvent(type, localNodeId, payload);
        byte[] line;
        try {
            line = objectMapper.writeValueAsBytes(event);
        } catch (Exception ex) {
            log.warn("集群事件序列化失败，事件类型：{}，异常信息：{}", type, ex.getMessage());
            return;
        }
        emitEncodedLine(type, line);
    }

    void setRemoteFrameLimit(Object advertised) {
        if (advertised instanceof Integer limit && limit > 0) {
            remoteFrameLimit = limit;
        }
    }

    int remoteFrameLimit() {
        return remoteFrameLimit;
    }

    /** 仅在握手后有序发送任务内调用，按实际 JSON 字节数校验。 */
    boolean sendSyncFrame(ClusterEventType type, Map<String, Object> payload)
            throws com.fasterxml.jackson.core.JsonProcessingException {
        byte[] line = objectMapper.writeValueAsBytes(new ClusterEvent(type, localNodeId, payload));
        if (line.length > remoteFrameLimit) {
            log.warn("集群同步帧超出对端上限，节点：{}，类型：{}，字节数：{}，上限：{}",
                    remoteNodeId, type, line.length, remoteFrameLimit);
            return false;
        }
        return emitEncodedLine(type, line);
    }

    private boolean emitEncodedLine(ClusterEventType type, byte[] line) {
        // 接收端限额仅计算换行符前的内容。
        byte[] frame = Arrays.copyOf(line, line.length + 1);
        frame[line.length] = '\n';
        return emitFrame(type, Unpooled.wrappedBuffer(frame));
    }

    /***
    * 把编码后的帧写入出站汇聚点，失败时释放缓冲。
    * @author wcdk
    * @param type 事件类型
    * @param buffer 编码后的帧
    ***/
    private boolean emitFrame(ClusterEventType type, io.netty.buffer.ByteBuf buffer) {
        // 单写者串行化：unicast Sink 不保证多生产者线程安全
        synchronized (sendLock) {
            if (closed) {
                buffer.release();
                return false;
            }
            Sinks.EmitResult result = outboundSink.tryEmitNext(buffer);
            // 串行化后仍偶发非序列化失败时短暂让出 CPU，避免 Thread.yield 忙等污染事件循环
            for (int attempt = 0; attempt < 10 && result == Sinks.EmitResult.FAIL_NON_SERIALIZED; attempt++) {
                LockSupport.parkNanos(50_000L);
                result = outboundSink.tryEmitNext(buffer);
            }
            if (result.isSuccess()) {
                return true;
            }
            // 未入队的缓冲必须释放，避免包装内存泄漏
            buffer.release();
            if (result == Sinks.EmitResult.FAIL_OVERFLOW) {
                log.warn("集群出站缓冲写满，断开对等连接，远端节点：{}，缓冲上限：{}帧",
                        remoteNodeId, OUTBOUND_BUFFER_LIMIT);
                close();
            } else {
                log.warn("集群事件写出失败，事件类型：{}，远端节点：{}，原因：{}", type, remoteNodeId, result);
            }
            return false;
        }
    }

    /***
    * 发送握手 HELLO 报文，配置了集群凭据时一并携带用于对端校验。
    * @author wcdk
    ***/
    void sendHello() {
        send(ClusterEventType.HELLO, helloPayload());
    }

    /***
    * 发送握手应答，凭据与 HELLO 保持一致。
    * @author wcdk
    ***/
    void sendHelloAck() {
        send(ClusterEventType.HELLO_ACK, helloPayload());
    }

    /***
    * 构造握手负载：节点身份加可选的集群认证凭据。
    * @author wcdk
    * @return 握手负载
    ***/
    private Map<String, Object> helloPayload() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("nodeId", localNodeId);
        payload.put("maxFrameBytes", manager.clusterMaxFrameLength());
        payload.put("advertiseAddress", manager.advertisedAddress());
        String username = manager.clusterUsername();
        if (username != null) {
            payload.put("username", username);
            payload.put("password", manager.clusterPassword());
        }
        return payload;
    }

    /***
    * 发送心跳报文。
    * @author wcdk
    ***/
    void sendHeartbeat() {
        send(ClusterEventType.HEARTBEAT, Map.of("timestamp", System.currentTimeMillis()));
    }

    /***
    * 关闭本连接。
    * @author wcdk
    ***/
    public void close() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        closed = true;
        outboundQueue.close();
        try {
            connection.dispose();
        } catch (RuntimeException ex) {
            log.debug("关闭集群连接异常，远端节点：{}，异常信息：{}", remoteNodeId, ex.getMessage());
        }
    }

    /***
    * 标记连接关闭（由读链路终止时调用）。
    * @author wcdk
    ***/
    void markClosed() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        this.closed = true;
        outboundQueue.close();
    }

    @Override
    public String toString() {
        return "MqttClusterPeer{remoteNodeId='" + remoteNodeId + "', dialed=" + dialed
                + ", address=" + advertisedAddress + "}";
    }
}
