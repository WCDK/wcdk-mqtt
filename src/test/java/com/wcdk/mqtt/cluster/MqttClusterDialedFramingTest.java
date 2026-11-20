package com.wcdk.mqtt.cluster;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttAcl;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.fail;

/***
* 主动拨号侧行分帧测试：对端把 HELLO_ACK 拆成两次 TCP 写入，
* 缺少行解码器时会被当成两个非法 JSON 片段丢弃，连接无法建立。
* @author wcdk
***/
class MqttClusterDialedFramingTest {

    private static final long CONNECT_TIMEOUT_MILLIS = 12000;

    /***
    * 验证拨号连接在响应帧被拆分时仍能完成握手。
    * @author wcdk
    ***/
    @Test
    void dialedConnectionShouldDecodeFragmentedFrames() throws Exception {
        try (ServerSocket fakeServer = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            AtomicReference<Throwable> fakeFailure = new AtomicReference<>();
            Thread fakePeer = new Thread(() -> serveFragmentedAck(fakeServer, fakeFailure),
                    "fake-cluster-peer");
            fakePeer.setDaemon(true);
            fakePeer.start();

            MqttProperties properties = new MqttProperties();
            properties.getBroker().setPort(0);
            properties.getCluster().setEnabled(true);
            properties.getCluster().setNodeId("node-dialer");
            properties.getCluster().setBindHost("127.0.0.1");
            properties.getCluster().setBindPort(38941);
            properties.getCluster().setAdvertiseHost("127.0.0.1");
            properties.getCluster().setPeers(List.of("127.0.0.1:" + fakeServer.getLocalPort()));
            properties.getCluster().setReconnectDelayMillis(1000);
            properties.getCluster().setUsername("cluster-user");
            properties.getCluster().setPassword("cluster-secret");
            MqttSessionRegistry registry = new MqttSessionRegistry(properties,
                    new MqttAcl(properties), new MqttRetainedStore());
            MqttClusterManager manager = new MqttClusterManager(properties, registry, new ObjectMapper());
            manager.start();
            try {
                awaitConnected(manager, "fake-node");
            } finally {
                manager.stop();
            }
            if (fakeFailure.get() != null) {
                throw new AssertionError("模拟对等节点处理失败", fakeFailure.get());
            }
        }
    }

    private static void serveFragmentedAck(ServerSocket server, AtomicReference<Throwable> failure) {
        try (Socket socket = server.accept()) {
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            // 先读取对端 HELLO，确保连接已就绪
            reader.readLine();
            String ack = "{\"type\":\"HELLO_ACK\",\"from\":\"fake-node\",\"payload\":{"
                    + "\"nodeId\":\"fake-node\",\"advertiseAddress\":\"127.0.0.1:38999\","
                    + "\"username\":\"cluster-user\",\"password\":\"cluster-secret\"}}\n";
            byte[] bytes = ack.getBytes(StandardCharsets.UTF_8);
            int split = bytes.length / 2;
            OutputStream output = socket.getOutputStream();
            output.write(bytes, 0, split);
            output.flush();
            Thread.sleep(200L);
            output.write(bytes, split, bytes.length - split);
            output.flush();
            // 保持连接，持续读取心跳，直到测试关闭服务端
            while (reader.readLine() != null) {
                // 心跳与事件内容无需处理
            }
        } catch (Exception ex) {
            if (!(ex instanceof java.net.SocketException)) {
                failure.set(ex);
            }
        }
    }

    private static void awaitConnected(MqttClusterManager manager, String nodeId) {
        long deadline = System.currentTimeMillis() + CONNECT_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            boolean connected = manager.nodes().stream()
                    .anyMatch(state -> nodeId.equals(state.getNodeId()) && state.isConnected());
            if (connected) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                fail("等待拨号握手时被中断");
            }
        }
        fail("等待拨号连接在拆分帧下完成握手超时，当前节点状态：" + manager.nodes());
    }
}
