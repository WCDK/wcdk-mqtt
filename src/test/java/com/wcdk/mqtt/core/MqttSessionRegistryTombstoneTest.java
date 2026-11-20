package com.wcdk.mqtt.core;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import com.wcdk.mqtt.config.MqttProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 会话删除墓碑测试：覆盖本地删除墓碑记录、全量同步条目导出、墓碑驱逐陈旧快照，
* 以及新版本快照仍可覆盖墓碑。
* @author wcdk
***/
class MqttSessionRegistryTombstoneTest {

    private MqttSessionRegistry registry;

    @BeforeEach
    void setUp() {
        MqttProperties properties = new MqttProperties();
        properties.getBroker().setRetainedMessages(false);
        properties.getBroker().setOfflineQueue(true);
        registry = new MqttSessionRegistry(properties, new MqttAcl(properties), new MqttRetainedStore());
    }

    /***
    * 验证持久会话被强制移除后记录删除墓碑，并可通过全量同步导出。
    * @author wcdk
    ***/
    @Test
    void forceRemovePersistentSessionShouldRecordTombstone() {
        MqttSession session = new MqttSession("tombstone-local", false, null, "node-1");
        session.attach(new StubHandle());
        registry.register(session);
        session.subscribe("tombstone/#", 1);
        long version = session.stateVersion();

        assertThat(registry.forceRemove("tombstone-local")).isTrue();

        assertThat(registry.removedSnapshotEntries())
                .extracting(MqttSessionRegistry.SessionTombstone::clientId)
                .containsExactly("tombstone-local");
        assertThat(registry.removedSnapshotEntries().get(0).version()).isEqualTo(version);
    }

    /***
    * 验证墓碑拒绝版本不高于删除版本的陈旧快照，同时接受更新版本的快照。
    * @author wcdk
    ***/
    @Test
    void tombstoneShouldRejectStaleSnapshotAndAcceptNewerOne() {
        registry.recordSessionTombstone("tombstone-remote", 100L);

        MqttSession.SessionSnapshot stale = snapshot("tombstone-remote", "node-2", 100L);
        registry.putRemoteSnapshot(stale);
        assertThat(registry.remoteSnapshots()).doesNotContainKey("tombstone-remote");

        MqttSession.SessionSnapshot newer = snapshot("tombstone-remote", "node-2", 101L);
        registry.putRemoteSnapshot(newer);
        assertThat(registry.remoteSnapshots()).containsKey("tombstone-remote");
        // 新版本快照到达后墓碑被清除
        assertThat(registry.removedSnapshotEntries()).isEmpty();
    }

    /***
    * 验证全量同步墓碑按版本清除远端快照与离线缓冲，且迟到旧删除指令不会误删新会话。
    * @author wcdk
    ***/
    @Test
    void applyingTombstoneShouldRemoveSnapshotAndPendingOffline() {
        MqttSession.SessionSnapshot snapshot = snapshot("tombstone-cleanup", "node-2", 10L);
        registry.putRemoteSnapshot(snapshot);
        registry.deliver(message("tombstone-cleanup/topic", 1));
        assertThat(registry.pendingOfflineCount("tombstone-cleanup")).isEqualTo(1);

        registry.removeRemoteSnapshot("tombstone-cleanup", 10L, null);

        assertThat(registry.remoteSnapshots()).doesNotContainKey("tombstone-cleanup");
        assertThat(registry.pendingOfflineCount("tombstone-cleanup")).isZero();

        // 更新的会话快照可以重新建立，说明墓碑只清理版本不高于自身的状态
        registry.putRemoteSnapshot(snapshot("tombstone-cleanup", "node-2", 11L));
        assertThat(registry.remoteSnapshots()).containsKey("tombstone-cleanup");
    }

    private MqttSession.SessionSnapshot snapshot(String clientId, String nodeId, long version) {
        MqttSession.SessionSnapshot snapshot = new MqttSession.SessionSnapshot();
        snapshot.setClientId(clientId);
        snapshot.setOwnerNodeId(nodeId);
        snapshot.setOnline(false);
        snapshot.setCleanSession(false);
        snapshot.setProtocolLevel(4);
        snapshot.setStateVersion(version);
        Map<String, Integer> subscriptions = new LinkedHashMap<>();
        subscriptions.put("tombstone-cleanup/#", 1);
        snapshot.setSubscriptions(subscriptions);
        return snapshot;
    }

    private MqttBrokerMessage message(String topic, int qos) {
        return new MqttBrokerMessage(null, topic, "payload".getBytes(StandardCharsets.UTF_8), qos, false);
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
