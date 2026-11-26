package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttBrokerMessage;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionListener;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/***
* 本地状态日志：QoS 大于 0 的消息在确认前先落盘，会话与保留消息变更也写入日志，
* 进程重启时先加载状态快照再回放日志，恢复已确认但尚未投递的消息。
* 写入采用组提交，单线程刷盘，不引入主节点或外部中间件。
*
* @author wcdk
***/
@Component
public class BrokerJournal implements SmartLifecycle, MqttSessionListener {

    private static final Logger log = LoggerFactory.getLogger(BrokerJournal.class);

    private static final String TYPE_MESSAGE = "MSG";
    private static final String TYPE_RETAINED = "RET";
    private static final String TYPE_SESSION = "SES";
    private static final String TYPE_SESSION_REMOVE = "SRM";

    private final MqttProperties properties;
    private final MqttSessionRegistry registry;
    private final MqttRetainedStore retainedStore;
    private final ObjectMapper objectMapper;

    private final Object ioLock = new Object();
    private final LinkedBlockingQueue<Pending> pending = new LinkedBlockingQueue<>();

    private volatile ClusterJournal journal;
    private volatile Path directory;
    private volatile Path journalPath;
    private volatile Path snapshotPath;
    private volatile ExecutorService writer;
    private volatile ScheduledExecutorService compactor;
    private volatile boolean failed;
    private volatile boolean running;
    private volatile boolean replaying;
    private volatile boolean listenerRegistered;

    /** 已提交但尚未刷盘的条目数，压缩前必须等待其归零 */
    private int inFlight;

    public BrokerJournal(MqttProperties properties,
                         MqttSessionRegistry registry,
                         MqttRetainedStore retainedStore,
                         ObjectMapper objectMapper) {
        this.properties = properties;
        this.registry = registry;
        this.retainedStore = retainedStore;
        this.objectMapper = objectMapper;
    }

    /***
    * 先于 MQTT 服务端与集群启动，确保回放完成后才接受客户端接入。
    * @author wcdk
    * @return 生命周期阶段
    ***/
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 100;
    }

    /***
    * 打开日志、回放状态并启动组提交线程。
    * @author wcdk
    ***/
    @Override
    public void start() {
        if (!properties.getPersistence().isEnabled()) {
            log.info("本地状态日志已在配置中关闭，重启后仅保留内存状态");
            return;
        }
        resolvePaths();
        try {
            Files.createDirectories(directory);
            replaying = true;
            List<MqttBrokerMessage> messages = new ArrayList<>();
            Set<String> seenMessageIds = new HashSet<>();
            journal = new ClusterJournal(journalPath, maxRecordBytes(), (offset, record) -> {
                JsonNode node = objectMapper.readTree(record);
                String type = node.path("t").asText();
                switch (type) {
                    case TYPE_MESSAGE -> {
                        MqttBrokerMessage message = decodeMessage(node, false);
                        if (message != null && seenMessageIds.add(message.messageId())) {
                            messages.add(message);
                        }
                    }
                    case TYPE_RETAINED -> {
                        MqttBrokerMessage message = decodeMessage(node, true);
                        if (message != null) {
                            retainedStore.store(message, node.path("v").asLong());
                        }
                    }
                    case TYPE_SESSION -> {
                        MqttSession.SessionSnapshot snapshot = objectMapper.treeToValue(
                                node.path("s"), MqttSession.SessionSnapshot.class);
                        registry.restoreLocalSession(snapshot);
                    }
                    case TYPE_SESSION_REMOVE -> registry.restoreSessionRemoval(
                            node.path("c").asText(), node.path("v").asLong());
                    default -> log.warn("忽略未知类型的集群日志记录：{}", type);
                }
            });
            loadSnapshot();
            // 消息最后回放：先恢复会话订阅，保证离线缓冲能够按订阅重新入队
            for (MqttBrokerMessage message : messages) {
                registry.deliver(message);
            }
            replayedMessageCount = messages.size();
            replaying = false;
        } catch (Exception ex) {
            replaying = false;
            throw new IllegalStateException("本地状态日志回放失败：" + ex.getMessage(), ex);
        }
        journalFailed(false);
        running = true;
        startWriter();
        startCompactor();
        retainedStore.setChangeListener(this::onRetainedChanged);
        if (!listenerRegistered) {
            registry.addSessionListener(this);
            listenerRegistered = true;
        }
        log.info("本地状态日志已启动，目录：{}，回放消息数：{}", directory, replayedMessageCount);
    }

    private int replayedMessageCount;

    private void resolvePaths() {
        String configured = properties.getPersistence().getPath();
        directory = Paths.get(configured == null || configured.isBlank() ? "./data/wcdk-mqtt" : configured);
        journalPath = directory.resolve("state.log");
        snapshotPath = directory.resolve("state.snapshot");
    }

    /***
    * 单条记录上限按最坏会话快照推算，避免大负载快照被日志拒绝。
    * @author wcdk
    * @return 记录字节上限
    ***/
    private int maxRecordBytes() {
        int configured = properties.getPersistence().getMaxRecordBytes();
        if (configured > 0) {
            return configured;
        }
        return Math.min(Integer.MAX_VALUE - 8, ClusterFraming.resolveMaxFrameLength(properties) + 1024 * 1024);
    }

    private void startWriter() {
        writer = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "mqtt-journal-writer");
            thread.setDaemon(true);
            return thread;
        });
        writer.execute(this::writeLoop);
    }

    private void startCompactor() {
        int seconds = Math.max(10, properties.getPersistence().getCompactCheckSeconds());
        compactor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "mqtt-journal-compactor");
            thread.setDaemon(true);
            return thread;
        });
        compactor.scheduleWithFixedDelay(this::compactIfNeeded, seconds, seconds, TimeUnit.SECONDS);
    }

    /***
    * 组提交循环：最多等待一个窗口，把窗口内的记录合并成一次刷盘。
    * @author wcdk
    ***/
    private void writeLoop() {
        int waitMillis = Math.max(1, properties.getPersistence().getGroupCommitMillis());
        while (running && !Thread.currentThread().isInterrupted()) {
            Pending first;
            try {
                first = pending.poll(waitMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            }
            if (first == null) {
                // 停止后把已提交记录写完再退出，避免停止瞬间丢失确认过的消息
                if (!running && pending.isEmpty()) {
                    return;
                }
                continue;
            }
            List<Pending> batch = new ArrayList<>();
            batch.add(first);
            pending.drainTo(batch, 511);
            List<byte[]> records = new ArrayList<>(batch.size());
            for (Pending item : batch) {
                records.add(item.bytes());
            }
            synchronized (ioLock) {
                try {
                    ClusterJournal current = journal;
                    if (current == null) {
                        throw new IOException("本地状态日志尚未打开");
                    }
                    current.appendAll(records);
                    for (Pending item : batch) {
                        if (item.future() != null) {
                            item.future().complete(null);
                        }
                    }
                } catch (IOException | RuntimeException ex) {
                    journalFailed(true);
                    log.error("本地状态日志写入失败，后续持久写入将被拒绝，异常信息：{}", ex.getMessage(), ex);
                    for (Pending item : batch) {
                        if (item.future() != null) {
                            item.future().completeExceptionally(ex);
                        }
                    }
                } finally {
                    inFlight -= batch.size();
                    ioLock.notifyAll();
                }
            }
        }
    }

    /***
    * 消息在确认前必须落盘：QoS 大于 0 时同步等待组提交完成。
    * 仅供非事件循环线程调用；Netty IO 线程应使用 {@link #appendMessageAsync(MqttBrokerMessage)}。
    * @author wcdk
    * @param message 待发布消息
    ***/
    public void appendMessage(MqttBrokerMessage message) {
        await(appendMessageAsync(message));
    }

    /***
    * 异步提交一条消息，返回的 future 在组提交刷盘完成后完成。
    * 调用线程不会被阻塞，供 MQTT 事件循环在投递与确认前等待持久化。
    * @author wcdk
    * @param message 待发布消息
    * @return 刷盘完成信号；无需持久化时立即完成
    ***/
    public CompletableFuture<Void> appendMessageAsync(MqttBrokerMessage message) {
        if (!running || message == null || message.qos() <= 0) {
            return CompletableFuture.completedFuture(null);
        }
        ObjectNode node = objectMapper.createObjectNode();
        node.put("t", TYPE_MESSAGE);
        node.put("id", message.messageId());
        node.put("topic", message.topic());
        node.put("p", encodePayload(message.payload()));
        node.put("q", message.qos());
        return submit(node, true);
    }

    /***
    * 等待持久化完成，失败时抛出 unchecked 异常，调用方不得发送确认。
    * @author wcdk
    ***/
    private void await(CompletableFuture<Void> future) {
        if (future == null) {
            return;
        }
        try {
            future.get(Math.max(100, properties.getPersistence().getFlushTimeoutMillis()), TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            throw new IllegalStateException("本地状态日志刷盘超时，已拒绝消息确认", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("本地状态日志刷盘被中断，已拒绝消息确认", ex);
        } catch (java.util.concurrent.ExecutionException ex) {
            throw new IllegalStateException("本地状态日志刷盘失败，已拒绝消息确认：" + ex.getCause().getMessage(), ex);
        }
    }

    private CompletableFuture<Void> submit(ObjectNode node, boolean sync) {
        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(node);
        } catch (IOException ex) {
            throw new IllegalStateException("本地状态日志事件编码失败：" + ex.getMessage(), ex);
        }
        CompletableFuture<Void> future = sync ? new CompletableFuture<>() : null;
        synchronized (ioLock) {
            if (failed || journal == null) {
                if (future != null) {
                    future.completeExceptionally(new IllegalStateException("本地状态日志不可用"));
                }
                return future;
            }
            pending.add(new Pending(bytes, future));
            inFlight++;
        }
        return future;
    }

    /***
    * 保留消息变更监听，由存储层在版本真正更新后回调。
    * @author wcdk
    * @param entry 最新条目
    ***/
    private void onRetainedChanged(MqttRetainedStore.RetainedEntry entry) {
        if (replaying || entry == null || entry.message() == null) {
            return;
        }
        ObjectNode node = objectMapper.createObjectNode();
        node.put("t", TYPE_RETAINED);
        node.put("id", entry.message().messageId());
        node.put("topic", entry.message().topic());
        node.put("p", encodePayload(entry.message().payload()));
        node.put("q", entry.message().qos());
        node.put("v", entry.version());
        submit(node, false);
    }

    @Override
    public void onSessionChanged(MqttSession session) {
        if (replaying || session == null) {
            return;
        }
        MqttSession.SessionSnapshot snapshot = session.snapshot();
        // 离线队列由消息日志回放重建，增量快照不重复携带，避免重启后消息翻倍
        snapshot.setOfflineQueue(new ArrayList<>());
        ObjectNode node = objectMapper.createObjectNode();
        node.put("t", TYPE_SESSION);
        node.set("s", objectMapper.valueToTree(snapshot));
        submit(node, false);
    }

    @Override
    public void onSessionRemoved(MqttSession session) {
        if (replaying || session == null) {
            return;
        }
        ObjectNode node = objectMapper.createObjectNode();
        node.put("t", TYPE_SESSION_REMOVE);
        node.put("c", session.clientId());
        node.put("v", session.stateVersion());
        submit(node, false);
    }

    /***
    * 日志超过阈值时写全量快照并清空日志，避免日志无限增长。
    * @author wcdk
    ***/
    void compactIfNeeded() {
        ClusterJournal current = journal;
        if (current == null || failed) {
            return;
        }
        try {
            if (current.size() < Math.max(1024L, properties.getPersistence().getCompactThresholdBytes())) {
                return;
            }
            synchronized (ioLock) {
                long deadline = System.currentTimeMillis() + properties.getPersistence().getFlushTimeoutMillis();
                while (inFlight > 0 && System.currentTimeMillis() < deadline) {
                    ioLock.wait(50);
                }
                if (inFlight > 0) {
                    log.warn("本地状态日志仍有未完成写入，跳过本轮压缩，待写入数：{}", inFlight);
                    return;
                }
                byte[] snapshot = buildSnapshot();
                writeSnapshot(snapshot);
                current.truncate();
                log.info("本地状态日志压缩完成，快照字节数：{}", snapshot.length);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException ex) {
            log.warn("本地状态日志压缩失败，将在下一轮重试，异常信息：{}", ex.getMessage(), ex);
        }
    }

    private byte[] buildSnapshot() throws IOException {
        ObjectNode root = objectMapper.createObjectNode();
        ArrayNode retained = root.putArray("retained");
        for (MqttRetainedStore.RetainedEntry entry : retainedStore.entries()) {
            ObjectNode node = retained.addObject();
            node.put("id", entry.message().messageId());
            node.put("topic", entry.message().topic());
            node.put("p", encodePayload(entry.message().payload()));
            node.put("q", entry.message().qos());
            node.put("v", entry.version());
        }
        ArrayNode sessions = root.putArray("sessions");
        for (MqttSession session : registry.sessions()) {
            sessions.add(objectMapper.valueToTree(session.snapshot()));
        }
        ArrayNode tombstones = root.putArray("tombstones");
        for (MqttSessionRegistry.SessionTombstone tombstone : registry.removedSnapshotEntries()) {
            ObjectNode node = tombstones.addObject();
            node.put("c", tombstone.clientId());
            node.put("v", tombstone.version());
        }
        return objectMapper.writeValueAsBytes(root);
    }

    private void writeSnapshot(byte[] bytes) throws IOException {
        Path temporary = snapshotPath.resolveSibling(snapshotPath.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(channel, ByteBuffer.wrap(bytes));
            channel.force(true);
        }
        Files.move(temporary, snapshotPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private void loadSnapshot() throws IOException {
        if (!Files.isRegularFile(snapshotPath)) {
            return;
        }
        JsonNode root = objectMapper.readTree(Files.readAllBytes(snapshotPath));
        JsonNode retained = root.path("retained");
        if (retained.isArray()) {
            for (JsonNode node : retained) {
                MqttBrokerMessage message = decodeMessage(node, true);
                if (message != null) {
                    retainedStore.store(message, node.path("v").asLong());
                }
            }
        }
        JsonNode sessions = root.path("sessions");
        if (sessions.isArray()) {
            for (JsonNode node : sessions) {
                MqttSession.SessionSnapshot snapshot = objectMapper.treeToValue(node,
                        MqttSession.SessionSnapshot.class);
                registry.restoreLocalSession(snapshot);
            }
        }
        JsonNode tombstones = root.path("tombstones");
        if (tombstones.isArray()) {
            for (JsonNode node : tombstones) {
                registry.restoreSessionRemoval(node.path("c").asText(), node.path("v").asLong());
            }
        }
        log.info("本地状态日志快照已加载，文件：{}", snapshotPath);
    }

    private MqttBrokerMessage decodeMessage(JsonNode node, boolean retained) {
        String topic = node.path("topic").asText(null);
        String payload = node.path("p").asText("");
        if (topic == null || topic.isBlank()) {
            return null;
        }
        byte[] body = payload.isEmpty() ? new byte[0] : Base64.getDecoder().decode(payload);
        return new MqttBrokerMessage(node.path("id").asText(null), topic, body, node.path("q").asInt(), retained);
    }

    private static String encodePayload(byte[] payload) {
        return payload == null || payload.length == 0
                ? ""
                : Base64.getEncoder().encodeToString(payload);
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private void journalFailed(boolean value) {
        failed = value;
    }

    /***
    * 日志写入是否失败，失败后节点应拒绝持久写入。
    * @author wcdk
    * @return 失败返回 true
    ***/
    public boolean isFailed() {
        return failed;
    }

    @Override
    public void stop() {
        running = false;
        ExecutorService currentWriter = writer;
        if (currentWriter != null) {
            currentWriter.shutdown();
            try {
                currentWriter.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            writer = null;
        }
        ScheduledExecutorService currentCompactor = compactor;
        if (currentCompactor != null) {
            currentCompactor.shutdownNow();
            compactor = null;
        }
        ClusterJournal current = journal;
        if (current != null) {
            synchronized (ioLock) {
                try {
                    current.close();
                } catch (IOException ex) {
                    log.warn("关闭本地状态日志失败，异常信息：{}", ex.getMessage(), ex);
                }
            }
            journal = null;
        }
        log.info("本地状态日志已停止");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /***
    * 写入任务，sync 为 true 时携带完成句柄供发布线程等待。
    * @author wcdk
    ***/
    private record Pending(byte[] bytes, CompletableFuture<Void> future) {
    }
}
