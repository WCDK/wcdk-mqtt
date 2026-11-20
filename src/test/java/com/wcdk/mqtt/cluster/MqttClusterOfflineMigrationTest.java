package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.wcdk.mqtt.MqttBrokerApplication;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import com.wcdk.mqtt.protocol.MqttBrokerServer;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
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
* 离线会话跨节点迁移测试：客户端在节点 A 离线期间累积 QoS1 消息后改连节点 B，
* 验证原属主节点在接管时转交离线队列，消息不丢不重。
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
class MqttClusterOfflineMigrationTest {

    /** 集群端口动态分配，避免上次测试残留的 TIME_WAIT 导致绑定失败 */
    private static final int CLUSTER_PORT_A = freePort();
    private static final int CLUSTER_PORT_B = freePort();

    /** 等待集群握手与状态同步的最长毫秒数 */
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

    private static MqttClusterManager clusterManagerB;

    private static MqttBrokerServer brokerServerB;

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
                        "--wcdk.mqtt.cluster.username=cluster-user",
                        "--wcdk.mqtt.cluster.password=cluster-secret"
                });
        clusterManagerB = nodeBContext.getBean(MqttClusterManager.class);
        brokerServerB = nodeBContext.getBean(MqttBrokerServer.class);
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

    /***
    * 验证节点 A 离线期间累积的 QoS1 消息在客户端改连节点 B 时被转交并只投递一次。
    * @author wcdk
    ***/
    @Test
    void offlineQueueShouldMigrateWhenClientReconnectsToAnotherNode() throws Exception {
        awaitPeerConnected();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String clientId = "offline-migrate-" + suffix;
        String topic = "cluster/offline-migrate/" + suffix;

        // 1. 客户端在节点 A 建立持久订阅后断开，会话保留在节点 A
        MqttClient first = createClient(brokerServerA.port(), clientId, null);
        first.connect(connectOptions(false));
        first.subscribe(topic, 1);
        disconnect(first);
        assertThat(registryA.findByClientId(clientId)).isNotNull();

        // 2. 等待节点 B 同步到含订阅的会话快照
        awaitSnapshotWithSubscription(clientId);

        // 3. 客户端离线期间从节点 B 发布 QoS1 消息，节点 B 定向转发到属主节点 A 并写入离线队列
        String payload = "offline-migrate-payload";
        MqttClient publisher = createClient(brokerServerB.port(), "offline-pub-" + suffix, null);
        publisher.connect(connectOptions(true));
        publisher.publish(topic, bytes(payload), 1, false);
        awaitOfflineQueue(registryA.findByClientId(clientId), 1);
        disconnect(publisher);

        // 4. 模拟节点 B 未缓存该消息（真实场景为原节点重启/快照未同步），
        //    确保消息只能通过接管时的离线队列转交获得
        awaitPendingOffline(clientId, 1);
        registryB.clearPendingOffline(clientId);
        assertThat(registryB.pendingOfflineCount(clientId)).isZero();

        // 5. 客户端改连节点 B，应收到原节点转交的离线消息，且只收一次
        Collector collector = new Collector();
        MqttClient second = createClient(brokerServerB.port(), clientId, collector);
        second.connect(connectOptions(false));

        MqttMessage received = collector.await(10000);
        assertThat(received).isNotNull();
        assertThat(new String(received.getPayload(), StandardCharsets.UTF_8)).isEqualTo(payload);
        assertThat(collector.await(1000)).isNull();

        // 6. 原节点已释放本地副本，不再为迁移后的会话重复缓冲
        assertThat(awaitLocalSessionReleased(clientId)).isTrue();
        assertThat(registryB.findByClientId(clientId)).isNotNull();
        disconnect(second);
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

    private void awaitOfflineQueue(MqttSession session, int expected) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (session != null && session.offlineQueueSize() >= expected) {
                return;
            }
            sleep();
        }
        fail("等待节点 A 写入离线队列超时");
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

    private boolean awaitLocalSessionReleased(String clientId) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (registryA.findByClientId(clientId) == null) {
                return true;
            }
            sleep();
        }
        return false;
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

    private static void sleep() {
        try {
            Thread.sleep(200);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            fail("等待集群同步时被中断");
        }
    }

    private MqttClient createClient(int port, String clientId, Collector collector) throws Exception {
        MqttClient client = new MqttClient("tcp://127.0.0.1:" + port, clientId, new MemoryPersistence());
        if (collector != null) {
            client.setCallback(collector);
        }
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

    /***
    * 消息收集回调：把收到的消息放入阻塞队列供断言使用。
    * @author wcdk
    ***/
    private static final class Collector implements MqttCallback {

        private final BlockingQueue<MqttMessage> queue = new LinkedBlockingQueue<>();

        @Override
        public void connectionLost(Throwable cause) {
            // 测试中无预期断连，忽略
        }

        @Override
        public void messageArrived(String topic, MqttMessage message) {
            queue.offer(message);
        }

        @Override
        public void deliveryComplete(IMqttDeliveryToken token) {
            // QoS 发布确认无需额外处理
        }

        MqttMessage await(long timeoutMillis) throws InterruptedException {
            return queue.poll(timeoutMillis, TimeUnit.MILLISECONDS);
        }
    }
}
