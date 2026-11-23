package com.wcdk.mqtt.cluster;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttAcl;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 会话快照分片测试：超出对端帧上限的快照按消息条数拆开，接收端拼装还原完整状态。
* @author wcdk
***/
class MqttClusterSnapshotFragmentTest {

    /***
    * 大快照被拆成多个可发送片段，每片均小于帧上限。
    * @author wcdk
    ***/
    @Test
    void largeSnapshotShouldBeSplitIntoSendableFragments() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        MqttClusterManager manager = newManager(mapper);
        MqttSession.SessionSnapshot snapshot = snapshot(20, 4096);

        List<MqttSession.SessionSnapshot> fragments = manager.splitSnapshot(snapshot, 16 * 1024);

        assertThat(fragments.size()).isGreaterThan(1);
        for (MqttSession.SessionSnapshot fragment : fragments) {
            assertThat(mapper.writeValueAsBytes(fragment).length).isLessThan(16 * 1024);
            assertThat(fragment.getFragmentCount()).isEqualTo(fragments.size());
            assertThat(fragment.getSubscriptions()).containsEntry("telemetry/#", 1);
        }
    }

    /***
    * 接收端收齐分片后合并消息列表并登记为单个远端快照。
    * @author wcdk
    ***/
    @Test
    void fragmentsShouldBeMergedByReceiver() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        MqttSessionRegistry registry = newRegistry();
        MqttClusterManager manager = new MqttClusterManager(new MqttProperties(), registry, mapper);
        MqttSession.SessionSnapshot snapshot = snapshot(20, 4096);

        List<MqttSession.SessionSnapshot> fragments = manager.splitSnapshot(snapshot, 16 * 1024);
        manager.handleSessionBatch(Map.of("snapshots", fragments));

        MqttSession.SessionSnapshot merged = registry.remoteSnapshots().get("device-fragment");
        assertThat(merged).isNotNull();
        assertThat(merged.getOfflineQueue()).hasSize(20);
        assertThat(merged.getSubscriptions()).containsEntry("telemetry/#", 1);
        assertThat(merged.getFragmentCount()).isEqualTo(1);
    }

    /***
    * 小快照不分片，保持原有事件格式。
    * @author wcdk
    ***/
    @Test
    void smallSnapshotShouldNotBeSplit() {
        MqttClusterManager manager = newManager(new ObjectMapper());

        assertThat(manager.splitSnapshot(snapshot(1, 16), 1024 * 1024)).hasSize(1);
    }

    private MqttClusterManager newManager(ObjectMapper mapper) {
        return new MqttClusterManager(new MqttProperties(), newRegistry(), mapper);
    }

    private MqttSessionRegistry newRegistry() {
        MqttProperties properties = new MqttProperties();
        return new MqttSessionRegistry(properties, new MqttAcl(properties), new MqttRetainedStore());
    }

    private MqttSession.SessionSnapshot snapshot(int messageCount, int payloadBytes) {
        MqttSession.SessionSnapshot snapshot = new MqttSession.SessionSnapshot();
        snapshot.setClientId("device-fragment");
        snapshot.setOwnerNodeId("node-2");
        snapshot.setStateVersion(12345L);
        snapshot.setOnline(true);
        snapshot.getSubscriptions().put("telemetry/#", 1);
        String payload = Base64.getEncoder().encodeToString(
                "x".repeat(payloadBytes).getBytes(StandardCharsets.UTF_8));
        for (int i = 0; i < messageCount; i++) {
            MqttSession.SnapshotMessage item = new MqttSession.SnapshotMessage();
            item.setMessageId("message-" + i);
            item.setTopic("telemetry/" + i);
            item.setPayload(payload);
            item.setQos(1);
            snapshot.getOfflineQueue().add(item);
        }
        return snapshot;
    }
}
