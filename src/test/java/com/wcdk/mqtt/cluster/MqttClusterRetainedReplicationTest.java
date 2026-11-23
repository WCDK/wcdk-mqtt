package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.wcdk.mqtt.MqttBrokerApplication;
import com.wcdk.mqtt.core.MqttBrokerMessage;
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
* 保留消息跨节点复制测试：验证无任何订阅者的节点也能即时收到 retained 与删除墓碑，
* 同时确认普通消息仍按订阅定向转发、不会因本次修复放大集群流量。
* @author wcdk
***/
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "wcdk.mqtt.broker.port=0",
        "wcdk.mqtt.security.anonymous=true",
        "wcdk.mqtt.cluster.enabled=true",
        "wcdk.mqtt.cluster.node-id=node-a",
        "wcdk.mqtt.cluster.bind-host=127.0.0.1",
        "wcdk.mqtt.cluster.advertise-host=127.0.0.1",
        "wcdk.mqtt.cluster.reconnect-delay-millis=1000",
        "wcdk.mqtt.cluster.username=cluster-user",
        "wcdk.mqtt.cluster.password=cluster-secret"
})
class MqttClusterRetainedReplicationTest {

    /** 集群端口动态分配，避免上次测试残留的 TIME_WAIT 导致绑定失败 */
    private static final int CLUSTER_PORT_A = freePort();
    private static final int CLUSTER_PORT_B = freePort();

    /** 等待集群握手与消息同步的最长毫秒数 */
    private static final long SYNC_TIMEOUT_MILLIS = 15000;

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

    @Autowired
    private MqttClusterManager clusterManagerA;

    @Autowired
    private MqttBrokerServer brokerServerA;

    @Autowired
    private MqttSessionRegistry registryA;

    /** 第二个对等节点 node-b 的 Spring 上下文 */
    private static ConfigurableApplicationContext nodeBContext;

    /** 第二个对等节点的注册表，用于断言 retained 是否已复制 */
    private static MqttSessionRegistry registryB;

    /***
    * 启动第二个对等节点 node-b，与 node-a 通过回环地址互配对等。
    * @author wcdk
    ***/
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
                        "--wcdk.mqtt.cluster.bind-host=127.0.0.1",
                        "--wcdk.mqtt.cluster.bind-port=" + CLUSTER_PORT_B,
                        "--wcdk.mqtt.cluster.advertise-host=127.0.0.1",
                        "--wcdk.mqtt.cluster.peers[0]=127.0.0.1:" + CLUSTER_PORT_A,
                        "--wcdk.mqtt.cluster.reconnect-delay-millis=1000",
                        "--wcdk.mqtt.cluster.max-frame-bytes=98304",
                        "--wcdk.mqtt.cluster.username=cluster-user",
                        "--wcdk.mqtt.cluster.password=cluster-secret"
                });
        registryB = nodeBContext.getBean(MqttSessionRegistry.class);
    }

    /***
    * 关闭第二个对等节点，释放集群与接入端口。
    * @author wcdk
    ***/
    @AfterAll
    static void stopNodeB() {
        if (nodeBContext != null) {
            nodeBContext.close();
            nodeBContext = null;
        }
    }

    /** 验证重连全量同步遵守对端公布的较小帧上限。 */
    @Test
    void reconnectShouldSyncRetainedWithinRemoteFrameLimit() {
        awaitPeerConnected();
        stopNodeB();
        String prefix = "cluster/retained-sync/" + UUID.randomUUID() + "/主题\\";
        byte[] payload = new byte[64 * 1024];
        try {
            for (int i = 0; i < 12; i++) {
                registryA.retainedStore().store(new MqttBrokerMessage(null, prefix + i, payload, 1, true));
            }
            startNodeB();
            for (int i = 0; i < 12; i++) {
                String topic = prefix + i;
                awaitRetainedPresent(topic);
                assertThat(registryB.retainedStore().findByFilter(topic).getFirst().payload())
                        .containsExactly(payload);
            }
        } finally {
            for (int i = 0; i < 12; i++) {
                registryA.retainedStore().store(new MqttBrokerMessage(null, prefix + i, new byte[0], 1, true));
            }
        }
    }

    /***
    * 验证节点 B 没有任何订阅时，节点 A 发布的 retained 仍会即时复制到 B；
    * 随后发布空负载墓碑，B 上的保留消息被删除。
    * @author wcdk
    ***/
    @Test
    void retainedShouldReplicateToNodeWithoutSubscribers() throws Exception {
        awaitPeerConnected();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String topic = "cluster/retained/" + suffix;

        MqttClient publisher = connect("retained-pub-" + suffix);
        try {
            publisher.publish(topic, bytes("retained-value"), 1, true);
            awaitRetainedPresent(topic);

            MqttBrokerMessage replicated = registryB.retainedStore().findByFilter(topic).stream()
                    .filter(message -> topic.equals(message.topic()))
                    .findFirst()
                    .orElse(null);
            assertThat(replicated).isNotNull();
            assertThat(new String(replicated.payload(), StandardCharsets.UTF_8)).isEqualTo("retained-value");
            assertThat(registryB.retainedStore().versionOf(topic)).isPositive();
            assertThat(clusterManagerA.retainedBroadcastCount()).isPositive();

            publisher.publish(topic, new byte[0], 1, true);
            awaitRetainedRemoved(topic);
            assertThat(registryB.retainedStore().findByFilter(topic)).isEmpty();
        } finally {
            disconnect(publisher);
        }
    }

    /***
    * 回归验证：节点 B 无匹配订阅时，普通消息仍不向 B 转发，集群定向逻辑未被 retained 广播改写。
    * @author wcdk
    ***/
    @Test
    void nonRetainedPublishWithoutRemoteSubscriberShouldStayDirected() throws Exception {
        awaitPeerConnected();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String topic = "cluster/directed/" + suffix;
        long directedBefore = clusterManagerA.directedBroadcastCount();

        MqttClient publisher = connect("directed-pub-" + suffix);
        try {
            publisher.publish(topic, bytes("directed-value"), 1, false);
            Thread.sleep(800);

            assertThat(clusterManagerA.directedBroadcastCount()).isEqualTo(directedBefore);
            assertThat(clusterManagerA.pendingPeerPublishCount()).isZero();
            assertThat(registryB.retainedStore().versionOf(topic)).isZero();
        } finally {
            disconnect(publisher);
        }
    }

    private void awaitRetainedPresent(String topic) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (registryB.retainedStore().versionOf(topic) > 0) {
                return;
            }
            sleep();
        }
        fail("等待 retained 复制到节点 B 超时，主题：" + topic);
    }

    private void awaitRetainedRemoved(String topic) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (registryB.retainedStore().findByFilter(topic).isEmpty()) {
                return;
            }
            sleep();
        }
        fail("等待 retained 删除墓碑同步到节点 B 超时，主题：" + topic);
    }

    private static void sleep() {
        try {
            Thread.sleep(200);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            fail("等待集群同步时被中断");
        }
    }

    private void awaitPeerConnected() {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (clusterManagerA.connectedPeerCount() == 1) {
                return;
            }
            sleep();
        }
        fail("等待节点 A 与节点 B 握手超时，当前节点状态：" + clusterManagerA.nodes());
    }

    private MqttClient connect(String clientId) throws Exception {
        MqttClient client = new MqttClient("tcp://127.0.0.1:" + brokerServerA.port(), clientId,
                new MemoryPersistence());
        MqttConnectOptions options = new MqttConnectOptions();
        options.setCleanSession(true);
        options.setConnectionTimeout(5);
        options.setKeepAliveInterval(30);
        options.setAutomaticReconnect(false);
        client.connect(options);
        return client;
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
