package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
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
* 集群发送顺序测试：节点断连期间缓存消息，重连后先补发积压再发送实时消息，
* 验证同一连接的事件严格 FIFO，接收端顺序与发送端完全一致。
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
class MqttClusterOrderingTest {

    /** 集群端口动态分配，避免上次测试残留的 TIME_WAIT 导致绑定失败 */
    private static final int CLUSTER_PORT_A = freePort();
    private static final int CLUSTER_PORT_B = freePort();

    /** 等待集群握手与消息同步的最长毫秒数 */
    private static final long SYNC_TIMEOUT_MILLIS = 20000;
    /** 断连期间积压的消息条数 */
    private static final int BUFFERED_COUNT = 40;
    /** 重连后实时发送的消息条数 */
    private static final int LIVE_COUNT = 40;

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
    * 验证断连期间积压的 40 条消息在重连后先于 40 条实时消息送达，整体严格递增且不丢失。
    * @author wcdk
    ***/
    @Test
    void bufferedPublishesShouldPrecedeLiveOnesAfterReconnect() throws Exception {
        awaitPeerConnected();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String topic = "cluster/ordering/" + suffix;

        SequenceCollector collector = new SequenceCollector();
        MqttClient subscriber = new MqttClient("tcp://127.0.0.1:" + brokerServerB.port(),
                "ordering-sub-" + suffix, new MemoryPersistence());
        subscriber.setCallback(collector);
        subscriber.connect(connectOptions(false));
        subscriber.subscribe(topic, 0);
        awaitSnapshotWithSubscription("ordering-sub-" + suffix);

        // 1. 断开 A 与 B 的对等连接，模拟节点离线
        closePeers(clusterManagerA);
        awaitPeerDisconnected();

        MqttClient publisher = new MqttClient("tcp://127.0.0.1:" + brokerServerA.port(),
                "ordering-pub-" + suffix, new MemoryPersistence());
        publisher.connect(connectOptions(true));
        try {
            // 2. 断连期间发布 40 条，全部进入节点级补发缓冲
            for (int i = 0; i < BUFFERED_COUNT; i++) {
                publisher.publish(topic, sequencePayload(i), 0, false);
            }
            awaitPendingPublishes(BUFFERED_COUNT);

            // 3. 重连后立即发布 40 条实时消息，与积压补发竞争同一连接
            awaitPeerConnected();
            for (int i = BUFFERED_COUNT; i < BUFFERED_COUNT + LIVE_COUNT; i++) {
                publisher.publish(topic, sequencePayload(i), 0, false);
            }

            int expected = BUFFERED_COUNT + LIVE_COUNT;
            collector.awaitCount(expected);
            List<Integer> received = collector.snapshot();
            assertThat(received).hasSize(expected);
            // 补发必须先于实时消息，且整体严格递增
            for (int i = 0; i < expected; i++) {
                assertThat(received.get(i)).as("第 %d 条消息顺序", i).isEqualTo(i);
            }
            assertThat(clusterManagerA.pendingPeerPublishCount()).isZero();
        } finally {
            disconnect(publisher);
            disconnect(subscriber);
        }
    }

    private void awaitPendingPublishes(int expected) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (clusterManagerA.pendingPeerPublishCount() >= expected) {
                return;
            }
            sleep();
        }
        fail("等待节点 A 缓冲跨节点消息超时，当前数量：" + clusterManagerA.pendingPeerPublishCount());
    }

    private void awaitSnapshotWithSubscription(String clientId) {
        long deadline = System.currentTimeMillis() + SYNC_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            MqttSession.SessionSnapshot snapshot = registryA.remoteSnapshots().get(clientId);
            if (snapshot != null && snapshot.getSubscriptions() != null
                    && !snapshot.getSubscriptions().isEmpty()) {
                return;
            }
            sleep();
        }
        fail("等待节点 A 同步订阅快照超时，客户端ID：" + clientId);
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

    /***
    * 通过反射关闭管理器持有的全部对等连接，用于模拟网络中断。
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

    private static void sleep() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            fail("等待集群同步时被中断");
        }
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

    private byte[] sequencePayload(int sequence) {
        return String.valueOf(sequence).getBytes(StandardCharsets.UTF_8);
    }

    /***
    * 消息序号收集回调：按到达顺序记录负载中的整数序号。
    * @author wcdk
    ***/
    private static final class SequenceCollector implements MqttCallback {

        private final Queue<Integer> received = new ConcurrentLinkedQueue<>();

        private final CountDownLatch latch = new CountDownLatch(BUFFERED_COUNT + LIVE_COUNT);

        @Override
        public void connectionLost(Throwable cause) {
            // 测试中订阅端保持连接，忽略
        }

        @Override
        public void messageArrived(String topic, MqttMessage message) {
            received.offer(Integer.parseInt(new String(message.getPayload(), StandardCharsets.UTF_8)));
            latch.countDown();
        }

        @Override
        public void deliveryComplete(IMqttDeliveryToken token) {
            // QoS0 无需确认
        }

        List<Integer> snapshot() {
            return List.copyOf(received);
        }

        void awaitCount(int expected) throws InterruptedException {
            if (!latch.await(SYNC_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS) || received.size() < expected) {
                fail("等待消息到达超时，已收到：" + received.size() + "，期望：" + expected);
            }
        }
    }
}
