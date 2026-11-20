package com.wcdk.mqtt.core;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.wcdk.mqtt.config.MqttProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 远端离线持久会话索引测试：覆盖按主题定向缓冲、在线快照隔离、$ 系统主题隔离、
* 索引清理与离线缓冲容量裁剪，确保发布路径不随远端快照总数线性增长。
* @author wcdk
***/
class MqttSessionRegistryOfflineIndexTest {

    private MqttSessionRegistry registry;

    private MqttProperties properties;

    @BeforeEach
    void setUp() {
        properties = new MqttProperties();
        properties.getBroker().setRetainedMessages(false);
        properties.getBroker().setOfflineQueue(true);
        properties.getBroker().setMaxOfflineMessages(100);
        registry = new MqttSessionRegistry(properties, new MqttAcl(properties), new MqttRetainedStore());
    }

    /***
    * 验证离线缓冲只读取命中主题的候选快照：一万个不同首层字面量的远端快照下，
    * 一条发布只触碰真正命中的那个快照，不再遍历全部 remoteSnapshots。
    * @author wcdk
    ***/
    @Test
    void bufferingShouldOnlyTouchMatchingRemoteSnapshots() {
        AtomicInteger totalReads = new AtomicInteger();
        CountingSnapshot target = countingSnapshot("target", "node-2", totalReads, "bench500/state");
        registry.putRemoteSnapshot(target);
        for (int i = 0; i < 10_000; i++) {
            if (i == 500) {
                continue;
            }
            registry.putRemoteSnapshot(countingSnapshot("remote-" + i, "node-2", totalReads, "bench" + i + "/state"));
        }
        totalReads.set(0);

        registry.deliver(message("bench500/state", 1));

        assertThat(registry.pendingOfflineCount("target")).isEqualTo(1);
        // 仅命中候选会被读取订阅表，其余快照完全不参与本次发布
        assertThat(totalReads.get()).isEqualTo(1);
        assertThat(registry.pendingOfflineCount()).isEqualTo(1);
    }

    /***
    * 验证通配过滤器命中、同一会话多过滤器命中只缓冲一次，且不同会话各自入队。
    * @author wcdk
    ***/
    @Test
    void wildcardMatchesShouldBufferOncePerSession() {
        Map<String, Integer> multiFilters = new LinkedHashMap<>();
        multiFilters.put("it/+/temp", 1);
        multiFilters.put("it/#", 1);
        registry.putRemoteSnapshot(offlineSnapshot("multi", "node-2", multiFilters));
        registry.putRemoteSnapshot(offlineSnapshot("other", "node-3", Map.of("it/+/temp", 2)));

        registry.deliver(message("it/a/temp", 1));

        assertThat(registry.pendingOfflineCount("multi")).isEqualTo(1);
        assertThat(registry.pendingOfflineCount("other")).isEqualTo(1);
        assertThat(registry.pendingOfflineCount()).isEqualTo(2);
    }

    /***
    * 验证在线远端快照不会进入离线缓冲，快照转为离线后索引自动登记。
    * @author wcdk
    ***/
    @Test
    void onlineSnapshotShouldNotBeBufferedAndOfflineTransitionShouldIndex() {
        MqttSession.SessionSnapshot online = snapshot("toggle", "node-2", true, Map.of("toggle/#", 1));
        registry.putRemoteSnapshot(online);

        registry.deliver(message("toggle/a", 1));
        assertThat(registry.pendingOfflineCount("toggle")).isZero();

        MqttSession.SessionSnapshot offline = snapshot("toggle", "node-2", false, Map.of("toggle/#", 1));
        offline.setStateVersion(1L);
        registry.putRemoteSnapshot(offline);

        registry.deliver(message("toggle/a", 1));
        assertThat(registry.pendingOfflineCount("toggle")).isEqualTo(1);
    }

    /***
    * 验证 $ 系统主题不被离线通配索引命中，显式 $SYS 过滤器仍可命中。
    * @author wcdk
    ***/
    @Test
    void systemTopicShouldBypassWildcardOfflineIndex() {
        registry.putRemoteSnapshot(offlineSnapshot("wild", "node-2", Map.of("#", 1)));
        registry.putRemoteSnapshot(offlineSnapshot("sys", "node-3", Map.of("$SYS/#", 1)));

        registry.deliver(message("$SYS/broker/uptime", 1));

        assertThat(registry.pendingOfflineCount("wild")).isZero();
        assertThat(registry.pendingOfflineCount("sys")).isEqualTo(1);
    }

    /***
    * 验证移除快照或会话迁入本节点后离线索引被清理，不再缓冲消息。
    * @author wcdk
    ***/
    @Test
    void removingSnapshotOrRegisteringLocalSessionShouldClearOfflineIndex() {
        registry.putRemoteSnapshot(offlineSnapshot("removed", "node-2", Map.of("cleanup/#", 1)));
        registry.deliver(message("cleanup/a", 1));
        assertThat(registry.pendingOfflineCount("removed")).isEqualTo(1);

        registry.removeRemoteSnapshot("removed");
        registry.deliver(message("cleanup/a", 1));
        assertThat(registry.pendingOfflineCount("removed")).isZero();

        registry.putRemoteSnapshot(offlineSnapshot("migrated", "node-2", Map.of("cleanup/#", 1)));
        MqttSession local = new MqttSession("migrated", false, null, "node-1");
        local.attach(new StubHandle());
        registry.register(local);

        registry.deliver(message("cleanup/a", 1));
        assertThat(registry.pendingOfflineCount("migrated")).isZero();
    }

    /***
    * 验证离线缓冲按条数上限裁剪，超限时丢弃最旧消息并保持顺序。
    * @author wcdk
    ***/
    @Test
    void offlineBufferShouldDropOldestBeyondCapacity() {
        properties.getBroker().setMaxOfflineMessages(3);
        registry.putRemoteSnapshot(offlineSnapshot("capped", "node-2", Map.of("cap/#", 1)));

        for (int i = 0; i < 5; i++) {
            registry.deliver(message("cap/" + i, 1));
        }

        assertThat(registry.pendingOfflineCount("capped")).isEqualTo(3);
        assertThat(registry.pendingOfflineMessages("capped"))
                .extracting(MqttBrokerMessage::topic)
                .containsExactly("cap/2", "cap/3", "cap/4");
    }

    /***
    * 验证非持久离线快照（clean session）不登记离线索引。
    * @author wcdk
    ***/
    @Test
    void nonPersistentOfflineSnapshotShouldNotBeIndexed() {
        MqttSession.SessionSnapshot clean = snapshot("clean", "node-2", false, Map.of("clean/#", 1));
        clean.setCleanSession(true);
        clean.setProtocolLevel(4);
        registry.putRemoteSnapshot(clean);

        registry.deliver(message("clean/a", 1));

        assertThat(registry.pendingOfflineCount("clean")).isZero();
        // 定向转发索引不受影响，仍能定位属主节点
        assertThat(registry.remoteTargetNodes("clean/a")).containsExactly("node-2");
    }

    private MqttSession.SessionSnapshot offlineSnapshot(String clientId, String nodeId, Map<String, Integer> filters) {
        return snapshot(clientId, nodeId, false, filters);
    }

    private MqttSession.SessionSnapshot snapshot(String clientId, String nodeId, boolean online,
                                                 Map<String, Integer> filters) {
        MqttSession.SessionSnapshot snapshot = new MqttSession.SessionSnapshot();
        snapshot.setClientId(clientId);
        snapshot.setOwnerNodeId(nodeId);
        snapshot.setOnline(online);
        snapshot.setCleanSession(false);
        snapshot.setProtocolLevel(4);
        snapshot.setSubscriptions(new LinkedHashMap<>(filters));
        return snapshot;
    }

    private CountingSnapshot countingSnapshot(String clientId, String nodeId, AtomicInteger reads, String filter) {
        CountingSnapshot snapshot = new CountingSnapshot(reads);
        snapshot.setClientId(clientId);
        snapshot.setOwnerNodeId(nodeId);
        snapshot.setOnline(false);
        snapshot.setCleanSession(false);
        snapshot.setProtocolLevel(4);
        snapshot.setSubscriptions(Map.of(filter, 1));
        return snapshot;
    }

    private MqttBrokerMessage message(String topic, int qos) {
        return new MqttBrokerMessage(null, topic, "payload".getBytes(StandardCharsets.UTF_8), qos, false);
    }

    /***
    * 统计订阅表读取次数的快照桩，用于断言离线缓冲不做全量扫描。
    * @author wcdk
    ***/
    private static final class CountingSnapshot extends MqttSession.SessionSnapshot {

        private final AtomicInteger reads;

        private CountingSnapshot(AtomicInteger reads) {
            this.reads = reads;
        }

        @Override
        public Map<String, Integer> getSubscriptions() {
            reads.incrementAndGet();
            return super.getSubscriptions();
        }
    }

    /***
    * 最简连接句柄桩，注册本地会话时占位使用。
    * @author wcdk
    ***/
    private static final class StubHandle implements MqttConnectionHandle {

        @Override
        public boolean send(MqttBrokerMessage message, int qos, boolean retained,
                            int packetId, boolean duplicate) {
            return true;
        }

        @Override
        public void sendPubRel(int packetId) {
            // 单元测试无需真实写出
        }

        @Override
        public boolean isActive() {
            return true;
        }

        @Override
        public void close() {
            // 单元测试无需真实关闭
        }

        @Override
        public String remoteAddress() {
            return "stub";
        }
    }
}
