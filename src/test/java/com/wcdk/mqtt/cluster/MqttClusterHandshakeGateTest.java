package com.wcdk.mqtt.cluster;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 集群握手门禁与行分帧测试：验证认证前事件被拒绝、重复握手断开连接、
* 以及一个 JSON 帧被 TCP 拆分后仍能正确解析。
* @author wcdk
***/
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "wcdk.mqtt.broker.port=0",
        "wcdk.mqtt.security.anonymous=true",
        "wcdk.mqtt.cluster.enabled=true",
        "wcdk.mqtt.cluster.node-id=node-gate",
        "wcdk.mqtt.cluster.bind-host=127.0.0.1",
        "wcdk.mqtt.cluster.bind-port=38931",
        "wcdk.mqtt.cluster.advertise-host=127.0.0.1",
        "wcdk.mqtt.cluster.username=cluster-user",
        "wcdk.mqtt.cluster.password=cluster-secret"
})
class MqttClusterHandshakeGateTest {

    /** 测试上下文集群通道监听端口 */
    private static final int CLUSTER_PORT = 38931;

    /** 等待握手/断链的最长毫秒数 */
    private static final long WAIT_TIMEOUT_MILLIS = 8000;

    @Autowired
    private MqttSessionRegistry sessionRegistry;

    /***
    * 验证 HELLO 被拆成两次 TCP 写入后仍能拼成完整帧并收到 HELLO_ACK。
    * @author wcdk
    ***/
    @Test
    void fragmentedHelloShouldStillCompleteHandshake() throws Exception {
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            String hello = helloJson(uniqueNodeId());
            peer.sendFragmented(hello + "\n", hello.length() / 2);
            assertThat(peer.readUntil("HELLO_ACK", WAIT_TIMEOUT_MILLIS)).isTrue();
        }
    }

    /***
    * 验证认证前发送业务事件会被丢弃并断开连接，事件不得进入路由。
    * @author wcdk
    ***/
    @Test
    void eventBeforeHelloShouldBeRejected() throws Exception {
        String forgedClientId = "forged-" + UUID.randomUUID().toString().substring(0, 8);
        String event = "{\"type\":\"SESSION_UPSERT\",\"from\":\"rogue-node\",\"payload\":{\"snapshot\":{"
                + "\"clientId\":\"" + forgedClientId + "\",\"ownerNodeId\":\"rogue-node\","
                + "\"online\":true,\"stateVersion\":1}}}";
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            peer.send(event + "\n");
            assertThat(peer.awaitClosed(WAIT_TIMEOUT_MILLIS)).isTrue();
        }
        assertThat(sessionRegistry.remoteSnapshots()).doesNotContainKey(forgedClientId);
    }

    /***
    * 验证认证成功后再次发送 HELLO 会被视为协议违规并断开连接。
    * @author wcdk
    ***/
    @Test
    void repeatedHelloShouldCloseConnection() throws Exception {
        String hello = helloJson(uniqueNodeId());
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            peer.send(hello + "\n");
            assertThat(peer.readUntil("HELLO_ACK", WAIT_TIMEOUT_MILLIS)).isTrue();

            peer.send(hello + "\n");
            assertThat(peer.awaitClosed(WAIT_TIMEOUT_MILLIS)).isTrue();
        }
    }

    /***
    * 验证认证后事件声明的发送方与握手身份不一致时被丢弃并断开连接。
    * @author wcdk
    ***/
    @Test
    void forgedFromShouldBeRejectedAfterAuthentication() throws Exception {
        String nodeId = uniqueNodeId();
        String forgedClientId = "forged-from-" + UUID.randomUUID().toString().substring(0, 8);
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            peer.send(helloJson(nodeId) + "\n");
            assertThat(peer.readUntil("HELLO_ACK", WAIT_TIMEOUT_MILLIS)).isTrue();

            peer.send(sessionUpsert("rogue-node", forgedClientId, "rogue-node") + "\n");
            assertThat(peer.awaitClosed(WAIT_TIMEOUT_MILLIS)).isTrue();
        }
        assertThat(sessionRegistry.remoteSnapshots()).doesNotContainKey(forgedClientId);
    }

    /***
    * 验证快照属主与连接身份不一致时被忽略，且不会误断开正常连接。
    * @author wcdk
    ***/
    @Test
    void snapshotOwnerMismatchShouldBeIgnored() throws Exception {
        String nodeId = uniqueNodeId();
        String clientId = "owner-mismatch-" + UUID.randomUUID().toString().substring(0, 8);
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            peer.send(helloJson(nodeId) + "\n");
            assertThat(peer.readUntil("HELLO_ACK", WAIT_TIMEOUT_MILLIS)).isTrue();

            // 来源合法但声明的快照属主是第三方节点：丢弃快照，连接保持
            peer.send(sessionUpsert(nodeId, clientId, "rogue-node") + "\n");
            Thread.sleep(300L);
            assertThat(sessionRegistry.remoteSnapshots()).doesNotContainKey(clientId);

            // 随后发送属主一致的合法快照应被接受，证明连接仍可用
            peer.send(sessionUpsert(nodeId, clientId, nodeId) + "\n");
            assertThat(awaitSnapshot(clientId)).isTrue();
        }
    }

    /***
    * 验证滑动窗口内非法帧累计超过阈值后断开连接，避免单连接持续注入垃圾数据。
    * @author wcdk
    ***/
    @Test
    void malformedFramesShouldClosePeerAfterThreshold() throws Exception {
        String nodeId = uniqueNodeId();
        try (PeerConnection peer = new PeerConnection(CLUSTER_PORT)) {
            peer.send(helloJson(nodeId) + "\n");
            assertThat(peer.readUntil("HELLO_ACK", WAIT_TIMEOUT_MILLIS)).isTrue();

            for (int i = 0; i < MqttClusterPeer.MALFORMED_FRAME_LIMIT; i++) {
                peer.send("not-a-json-frame-" + i + "\n");
            }
            assertThat(peer.awaitClosed(WAIT_TIMEOUT_MILLIS)).isTrue();
        }
    }

    /***
    * 轮询等待快照被接收。
    * @author wcdk
    * @param clientId 客户端 ID
    * @return 在超时前出现返回 true
    ***/
    private boolean awaitSnapshot(String clientId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            if (sessionRegistry.remoteSnapshots().containsKey(clientId)) {
                return true;
            }
            Thread.sleep(50L);
        }
        return false;
    }

    /***
    * 构造会话快照事件报文。
    * @author wcdk
    * @param from 声明发送方
    * @param clientId 客户端 ID
    * @param ownerNodeId 声明快照属主
    * @return JSON 行
    ***/
    private static String sessionUpsert(String from, String clientId, String ownerNodeId) {
        return "{\"type\":\"SESSION_UPSERT\",\"from\":\"" + from + "\",\"payload\":{\"snapshot\":{"
                + "\"clientId\":\"" + clientId + "\",\"ownerNodeId\":\"" + ownerNodeId + "\","
                + "\"online\":true,\"stateVersion\":1}}}";
    }

    private static String uniqueNodeId() {
        return "gate-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static String helloJson(String nodeId) {
        return "{\"type\":\"HELLO\",\"from\":\"" + nodeId + "\",\"payload\":{"
                + "\"nodeId\":\"" + nodeId + "\",\"advertiseAddress\":\"127.0.0.1:38932\","
                + "\"username\":\"cluster-user\",\"password\":\"cluster-secret\"}}";
    }

    /***
    * 裸 TCP 对等端，按行读取并支持拆分写入与断链检测。
    * @author wcdk
    ***/
    private static final class PeerConnection implements AutoCloseable {

        private final Socket socket;
        private final InputStream input;
        private final OutputStream output;
        private final StringBuilder pending = new StringBuilder();
        private boolean eof;

        PeerConnection(int port) throws IOException {
            socket = new Socket();
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            socket.setSoTimeout(200);
            input = socket.getInputStream();
            output = socket.getOutputStream();
        }

        void send(String text) throws IOException {
            output.write(text.getBytes(StandardCharsets.UTF_8));
            output.flush();
        }

        /***
        * 拆成两次写入，间隔足够让两次写入落在不同的 TCP 读事件上。
        * @author wcdk
        ***/
        void sendFragmented(String text, int splitAt) throws Exception {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            int split = Math.max(1, Math.min(splitAt, bytes.length - 1));
            output.write(bytes, 0, split);
            output.flush();
            Thread.sleep(200L);
            output.write(bytes, split, bytes.length - split);
            output.flush();
        }

        boolean readUntil(String marker, long timeoutMillis) throws IOException {
            long deadline = System.currentTimeMillis() + timeoutMillis;
            while (true) {
                String line = readLine(deadline);
                if (line == null) {
                    return false;
                }
                if (line.contains(marker)) {
                    return true;
                }
            }
        }

        boolean awaitClosed(long timeoutMillis) throws IOException {
            long deadline = System.currentTimeMillis() + timeoutMillis;
            while (System.currentTimeMillis() < deadline) {
                if (readLine(deadline) == null && eof) {
                    return true;
                }
                if (eof) {
                    return true;
                }
            }
            return false;
        }

        /***
        * 读取一行，超时返回 null，对端关闭后 eof 置位。
        * @author wcdk
        ***/
        String readLine(long deadline) throws IOException {
            while (true) {
                int index = pending.indexOf("\n");
                if (index >= 0) {
                    String line = pending.substring(0, index);
                    pending.delete(0, index + 1);
                    return line;
                }
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    return null;
                }
                byte[] buffer = new byte[4096];
                int read;
                try {
                    read = input.read(buffer);
                } catch (SocketTimeoutException ex) {
                    continue;
                }
                if (read < 0) {
                    eof = true;
                    return null;
                }
                pending.append(new String(buffer, 0, read, StandardCharsets.UTF_8));
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
