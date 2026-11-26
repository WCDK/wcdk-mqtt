package com.wcdk.mqtt.cluster;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttAcl;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/***
* 集群 TLS 真实握手测试：使用自签证书与双向认证启动两个节点，
* 握手成功即证明 SslHandler 位于行解码器之前（否则加密字节会被按行切分）。
* @author wcdk
***/
class MqttClusterTlsIntegrationTest {

    private static final String STORE_PASSWORD = "changeit";

    private static final long CONNECT_TIMEOUT_MILLIS = 20000;

    @TempDir
    Path tempDir;

    /***
    * 双向认证握手成功且节点互相可见。
    * @author wcdk
    ***/
    @Test
    void mutualTlsHandshakeShouldConnectNodes() throws Exception {
        Path certFile = generateCertificate();
        int portA = freePort();

        MqttClusterManager nodeA = newNode("tls-a", portA, certFile, List.of());
        MqttClusterManager nodeB = newNode("tls-b", 0, certFile,
                List.of("127.0.0.1:" + portA));
        try {
            nodeA.start();
            nodeB.start();
            awaitConnected(nodeB, "tls-a");
            assertThat(nodeB.connectedPeerCount()).isEqualTo(1);
        } finally {
            nodeB.stop();
            nodeA.stop();
        }
    }

    private MqttClusterManager newNode(String nodeId, int bindPort, Path certFile, List<String> peers) {
        MqttProperties properties = new MqttProperties();
        properties.getBroker().setPort(0);
        properties.getCluster().setEnabled(true);
        properties.getCluster().setNodeId(nodeId);
        properties.getCluster().setBindHost("127.0.0.1");
        properties.getCluster().setBindPort(bindPort);
        properties.getCluster().setAdvertiseHost("127.0.0.1");
        properties.getCluster().setPeers(peers);
        properties.getCluster().setUsername("cluster-user");
        properties.getCluster().setPassword("cluster-secret");
        properties.getCluster().setReconnectDelayMillis(500);
        properties.getCluster().setTlsEnabled(true);
        properties.getCluster().setTlsCertPath(certFile.toString());
        properties.getCluster().setTlsKeyPath(certFile.toString());
        properties.getCluster().setTlsTrustCertPath(certFile.toString());
        MqttSessionRegistry registry = new MqttSessionRegistry(properties,
                new MqttAcl(properties), new MqttRetainedStore());
        return new MqttClusterManager(properties, registry, new ObjectMapper());
    }

    /***
    * 用 JDK 自带 keytool 生成自签密钥对，并导出为 Netty 可读取的 PEM。
    * 同一张证书同时用于服务端、客户端与信任库，满足双向认证最小闭环。
    * @author wcdk
    * @return 证书文件路径
    ***/
    private Path generateCertificate() throws Exception {
        Path keyStoreFile = tempDir.resolve("cluster.p12");
        Path keytool = Path.of(System.getProperty("java.home"), "bin",
                isWindows() ? "keytool.exe" : "keytool");
        Process process = new ProcessBuilder(keytool.toString(), "-genkeypair",
                "-alias", "cluster", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=localhost",
                "-ext", "SAN=IP:127.0.0.1",
                "-keystore", keyStoreFile.toString(), "-storetype", "PKCS12",
                "-storepass", STORE_PASSWORD, "-keypass", STORE_PASSWORD, "-noprompt")
                .redirectErrorStream(true)
                .start();
        assertThat(process.waitFor(30, TimeUnit.SECONDS)).isTrue();
        String toolOutput = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(process.exitValue()).as("keytool 执行失败：%s", toolOutput).isZero();

        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(keyStoreFile)) {
            keyStore.load(input, STORE_PASSWORD.toCharArray());
        }
        PrivateKey privateKey = (PrivateKey) keyStore.getKey("cluster", STORE_PASSWORD.toCharArray());
        Certificate certificate = keyStore.getCertificate("cluster");
        assertThat(privateKey).isNotNull();
        assertThat(certificate).isNotNull();

        Path pem = tempDir.resolve("cluster.pem");
        try (OutputStream output = Files.newOutputStream(pem)) {
            writePem(output, "CERTIFICATE", certificate.getEncoded());
            writePem(output, "PRIVATE KEY", privateKey.getEncoded());
        }
        return pem;
    }

    private static void writePem(OutputStream output, String type, byte[] der) throws Exception {
        output.write(("-----BEGIN " + type + "-----\n").getBytes(StandardCharsets.US_ASCII));
        String base64 = Base64.getEncoder().encodeToString(der);
        for (int i = 0; i < base64.length(); i += 64) {
            output.write(base64.substring(i, Math.min(i + 64, base64.length()))
                    .getBytes(StandardCharsets.US_ASCII));
            output.write('\n');
        }
        output.write(("-----END " + type + "-----\n").getBytes(StandardCharsets.US_ASCII));
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return socket.getLocalPort();
        }
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().contains("win");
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
                Thread.sleep(200L);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                fail("等待 TLS 集群握手时被中断");
            }
        }
        fail("等待 TLS 集群握手超时，当前节点状态：" + manager.nodes());
    }
}
