package com.wcdk.mqtt.cluster;

import java.lang.reflect.Field;
import java.time.Instant;
import java.util.concurrent.ConcurrentMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttAcl;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 节点状态清理测试：仅清理超过 TTL 的离线节点，在线与近期离线节点必须保留。
* @author wcdk
***/
class MqttClusterNodeStateTest {

    /***
    * 超过 TTL 的离线节点被清理，在线节点与 TTL 内离线节点保持不变。
    * @author wcdk
    ***/
    @Test
    void pruneShouldOnlyRemoveStaleOfflineNodes() throws Exception {
        MqttProperties properties = new MqttProperties();
        properties.getCluster().setNodeStateTtlHours(24);
        MqttSessionRegistry registry = new MqttSessionRegistry(properties,
                new MqttAcl(properties), new MqttRetainedStore());
        MqttClusterManager manager = new MqttClusterManager(properties, registry, new ObjectMapper());

        ConcurrentMap<String, ClusterNodeState> states = nodeStatesOf(manager);
        Instant now = Instant.now();
        states.put("stale", state("stale", false, now.minusSeconds(25 * 3600L)));
        states.put("fresh", state("fresh", false, now.minusSeconds(3600L)));
        states.put("online", state("online", true, now.minusSeconds(100 * 3600L)));

        assertThat(manager.pruneStaleNodeStates(now)).isEqualTo(1);
        assertThat(states).containsOnlyKeys("fresh", "online");
    }

    /***
    * 未配置 node-id 时构造期即生成并回写，供 Broker 与 Cluster 共享。
    * @author wcdk
    ***/
    @Test
    void nodeIdShouldBeResolvedDuringConstruction() {
        MqttProperties properties = new MqttProperties();
        MqttClusterManager manager = newManager(properties);

        assertThat(manager.nodeId()).isNotBlank();
        assertThat(properties.getCluster().getNodeId()).isEqualTo(manager.nodeId());
    }

    /***
    * 显式配置的 node-id 去除首尾空白后使用。
    * @author wcdk
    ***/
    @Test
    void configuredNodeIdShouldBeTrimmed() {
        MqttProperties properties = new MqttProperties();
        properties.getCluster().setNodeId("  node-fixed  ");
        MqttClusterManager manager = newManager(properties);

        assertThat(manager.nodeId()).isEqualTo("node-fixed");
        assertThat(properties.getCluster().getNodeId()).isEqualTo("node-fixed");
    }

    private static MqttClusterManager newManager(MqttProperties properties) {
        MqttSessionRegistry registry = new MqttSessionRegistry(properties,
                new MqttAcl(properties), new MqttRetainedStore());
        return new MqttClusterManager(properties, registry, new ObjectMapper());
    }

    private static ClusterNodeState state(String nodeId, boolean connected, Instant lastSeenAt) {
        ClusterNodeState state = new ClusterNodeState();
        state.setNodeId(nodeId);
        state.setConnected(connected);
        state.setLastSeenAt(lastSeenAt);
        return state;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentMap<String, ClusterNodeState> nodeStatesOf(MqttClusterManager manager)
            throws Exception {
        Field field = MqttClusterManager.class.getDeclaredField("nodeStates");
        field.setAccessible(true);
        return (ConcurrentMap<String, ClusterNodeState>) field.get(manager);
    }
}
