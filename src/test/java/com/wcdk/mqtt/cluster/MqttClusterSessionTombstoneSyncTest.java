package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.wcdk.mqtt.MqttBrokerApplication;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import com.wcdk.mqtt.protocol.MqttBrokerServer;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;

/***
* 会话删除墓碑全量同步测试：节点 B 离线期间节点 A 删除持久会话，B 重连后
* 通过全量同步的墓碑清理陈旧快照与离线缓冲，不再复活已删除会话。
* @author wcdk
***/
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "wcdk.mqtt.broker.port=0",
        "wcdk.mqtt.security.anonymous=true",
        "wcdk.mqtt.cluster.enabled=true",
        "wcdk.mqtt.cluster.node-id=node-a",
        "wcdk.mqtt.cluster.quorum-enabled=false",
        "wcdk.mqtt.cluster.bind-host=127.0.0.1",
        "wcdk.mqtt.cluster.advertise-host=127.0.0.1",
        "wcdk.mqtt.cluster.reconnect-delay-millis=4000",
        "wcdk.mqtt.cluster.username=cluster-user",
        "wcdk.mqtt.cluster.password=cluster-secret"
})
class MqttClusterSessionTombstoneSyncTest {

    /** 集群端口动态分配，避免上次测试残留的 TIME_WAIT 导致绑定失败 */
    private static final int CLUSTER_PORT_A = freePort();
    private static final int CLUSTER_PORT_B = freePort();

    /** 等待集群握手与状态同步的最长毫秒数 */
    private static final long SYNC_TIMEOUT_MILLIS = 20000;

    @Autowired
    private MqttClusterManager clusterManagerA;

    @Autowired
    private MqttBrokerServer brokerServerA;

    @Autowired
    private MqttSessionRegistry registryA;

    private static ConfigurableApplicationContext nodeBContext;

    private static MqttClusterManager clusterManagerB;

    private static MqttBrokerServer brokerServerB;

    private static MqttSessionRegistry registryB;

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (IOException ex) {
            throw new IllegalStateException("无法分配测试集群端口", ex);
        }
    }

    @DynamicPropertySource
    static void clusterProperties(DynamicPropertyRegistry registry) {
        registry.add("wcdk.mqtt.cluster.bind-port", () -> CLUSTER_PORT_A);
        registry.add("wcdk.mqtt.cluster.peers[0]", () -> "127.0.0.1:" + CLUSTER_PORT_B);
    }

    @BeforeAll
    static void startNodeB() {
        nodeBContext = new SpringApplicationBuilder(MqttBrokerApplication.class)
                .web(WebApplicationType.REACTIVE)
                .run(new String[]{
                        "--server.port=0",
                        "--wcdk.mqtt.broker.port=0",
                        "--wcdk.mqtt.security.anonymous=true",
                        "--wcdk.mqtt.cluster.enabled=true",
                        "--wcdk.mqtt.cluster.node-id=node-b",
                        "--wcdk.mqtt.cluster.quorum-enabled=false",
                        "--wcdk.mqtt.cluster.bind-host=127.0.0.1",
                        "--wcdk.mqtt.cluster.bind-port=" + CLUSTER_PORT_B,
                        "--wcdk.mqtt.cluster.advertise-host=127.0.0.1",
                        "--wcdk.mqtt.cluster.peers[0]=127.0.0.1:" + CLUSTER_PORT_A,
                        "--wcdk.mqtt.cluster.reconnect-delay-millis=4000",
                        "--wcdk.mqtt.cluster.username=cluster-user",
                        "--wcdk.mqtt.cluster.password=cluster-secret"
                });
        clusterManagerB = nodeBContext.getBean(MqttClusterManager.class);
        brokerServerB = nodeBContext.getBean(MqttBrokerServer.class);
        registryB = nodeBContext.getBean(MqttSessionRegistry.class);
    }

    @AfterAll
    static void stopNodeB() {
        if (nodeBContext != null) {
            nodeBContext.close();
            nodeBContext = null;
        }
    }

    /***
    * 验证 B 离线期间的会话删除墓碑在重连全量同步后生效，陈旧快照与离线缓冲被清理。
    * @author wcdk
    ***/
    @Test
    void tombstoneShouldPurgeStaleSnapshotAfterPeerReconnect() throws Exception {
        awaitPeerConnected();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String clientId = "tombstone-sync-" + suffix;
        String topic = "cluster/tombstone/" + suffix;

        // 1. 节点 A 上建立持久会话并订阅后断开，等待 B 同步到快照
        MqttClient first = createClient(brokerServerA.port(), clientId);
        first.connect(connectOptions(false));
        first.subscribe(topic, 1);
        disconnect(first);
        awaitSnapshotWithSubscription(clientId);

        // 2. 断开 A 与 B 的对等连接，模拟节点 B 离线
        closePeers(clusterManagerA);
        awaitPeerDisconnected();

        // 3. B 离线期间仍会为陈旧快照缓冲消息，用于验证墓碑同时清理离线缓冲
        MqttClient publisher = createClient(brokerServerB.port(), "tombstone-pub-" + suffix);
        publisher.connect(connectOptions(true));
        publisher.publish(topic, bytes("stale"), 1, false);
        awaitPendingOffline(clientId, 1);
        disconnect(publisher);

        // 4. 节点 A 删除持久会话，产生删除墓碑；此时 B 离线收不到实时事件
        MqttSession session = registryA.findByClientId(clientId);
        assertThat(session).isNotNull();
        assertThat(registryA.forceRemove(clientId)).isTrue();
        assertThat(registryA.removedSnapshotEntries())
                .extracting(MqttSessionRegistry.SessionTombstone::clientId)
                .contains(clientId);

        // 5. B 重连后由全量同步的墓碑清理陈旧快照与离线缓冲
        awaitPeerConnected();
        awaitSnapshotRemoved(clientId);
        assertThat(registryB.pendingOfflineCount(clientId)).isZero();
        assertThat(registryB.remoteSnapshots()).doesNotContainKey(clientId);
    }

    /***
    * 通过反射关闭管理器持有的全部对等连接，用于模拟网络中断。
    * 测试类与生产代码同包，但连接表为私有字段，避免为测试暴露额外 API。
    * @author wcdk
    * @param manager 集群管理器
    ***/
    @SuppressWarnings("unchecked")
    private static void closePeers(MqttClusterManager manager) throws Exception {
        Field field = MqttClusterManager.class.getDeclaredField("peers");
        field.setAccessible(true);
        Map<String, MqttClusterPeer> peers = (Map<String, MqttClusterPeer>) field.get(manager);
        for (MqttClusterPeer peer : List.copyOf(peers.values())) {
            peer.close();
        }
    }

    private void awaitSnapshotRemoved(String clientId) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (!registryB.remoteSnapshots().containsKey(clientId)) {
                return;
            }
            sleep();
        }
        fail("等待节点 B 清除已删除会话快照超时，客户端ID：" + clientId);
    }

    private void awaitPendingOffline(String clientId, int expected) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (registryB.pendingOfflineCount(clientId) >= expected) {
                return;
            }
            sleep();
        }
        fail("等待节点 B 缓冲离线消息超时，客户端ID：" + clientId);
    }

    private void awaitSnapshotWithSubscription(String clientId) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            MqttSession.SessionSnapshot snapshot = registryB.remoteSnapshots().get(clientId);
            if (snapshot != null && snapshot.getSubscriptions() != null
                    && !snapshot.getSubscriptions().isEmpty()) {
                return;
            }
            sleep();
        }
        fail("等待节点 B 同步会话快照超时，客户端ID：" + clientId);
    }

    private void awaitPeerConnected() {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (clusterManagerA.connectedPeerCount() == 1 && clusterManagerB.connectedPeerCount() == 1) {
                return;
            }
            sleep();
        }
        fail("等待节点 A/B 握手超时，node-a=" + clusterManagerA.nodes()
                + "，node-b=" + clusterManagerB.nodes());
    }

    private void awaitPeerDisconnected() {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (clusterManagerA.connectedPeerCount() == 0 && clusterManagerB.connectedPeerCount() == 0) {
                return;
            }
            sleep();
        }
        fail("等待节点 A/B 断开超时，node-a=" + clusterManagerA.nodes()
                + "，node-b=" + clusterManagerB.nodes());
    }

    private static void sleep() {
        try {
            Thread.sleep(200);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            fail("等待集群同步时被中断");
        }
    }

    private MqttClient createClient(int port, String clientId) throws Exception {
        MqttClient client = new MqttClient("tcp://127.0.0.1:" + port, clientId, new MemoryPersistence());
        return client;
    }

    private MqttConnectOptions connectOptions(boolean cleanSession) {
        MqttConnectOptions options = new MqttConnectOptions();
        options.setCleanSession(cleanSession);
        options.setConnectionTimeout(5);
        options.setKeepAliveInterval(30);
        options.setAutomaticReconnect(false);
        return options;
    }

    private void disconnect(MqttClient client) {
        try {
            if (client.isConnected()) {
                client.disconnect(1000);
            }
            client.close();
        } catch (Exception ex) {
            // 测试收尾阶段忽略断开异常
        }
    }

    private byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
