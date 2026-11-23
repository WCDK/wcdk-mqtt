package com.wcdk.mqtt.protocol;

import java.io.File;

import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import com.wcdk.mqtt.service.MqttBrokerService;
import io.netty.channel.Channel;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.netty.Connection;
import reactor.netty.tcp.TcpServer;

/***
* MQTT 接入服务端，基于 Reactor Netty TCP 服务绑定端口并管理连接生命周期。
* @author wcdk
***/
@Component
public class MqttBrokerServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(MqttBrokerServer.class);

    private final MqttProperties properties;
    private final MqttSessionRegistry registry;
    private final MqttBrokerService brokerService;

    private volatile reactor.netty.DisposableServer server;
    private volatile reactor.netty.DisposableServer tlsServer;
    private volatile boolean running;

    public MqttBrokerServer(MqttProperties properties,
                            MqttSessionRegistry registry,
                            MqttBrokerService brokerService) {
        this.properties = properties;
        this.registry = registry;
        this.brokerService = brokerService;
    }

    /***
    * 绑定 MQTT 监听端口，编解码器必须插到 Reactor Netty 桥接处理器之前。
    * 启用 TLS 时额外绑定独立加密端口，原明文端口保持不变以兼容现有客户端。
    * @author wcdk
    ***/
    @Override
    public void start() {
        if (!properties.getBroker().isEnabled()) {
            log.info("MQTT Broker 已在配置中关闭，跳过端口绑定");
            return;
        }
        server = bindServer(properties.getBroker().getPort(), null);
        log.info("MQTT Broker 启动成功，监听地址：{}:{}",
                properties.getBroker().getHost(), server.port());
        if (properties.getBroker().isTlsEnabled()) {
            SslContext sslContext = buildTlsContext();
            tlsServer = bindServer(properties.getBroker().getTlsPort(), sslContext);
            log.info("MQTT Broker TLS 启动成功，监听地址：{}:{}",
                    properties.getBroker().getHost(), tlsServer.port());
        }
        running = true;
    }

    private reactor.netty.DisposableServer bindServer(int port, SslContext sslContext) {
        String nodeId = properties.getCluster().getNodeId();
        int maxPayloadSize = Math.max(1024, properties.getBroker().getMaxPayloadSize());
        TcpServer tcpServer = TcpServer.create()
                .host(properties.getBroker().getHost())
                .port(port);
        if (sslContext != null) {
            tcpServer = tcpServer.secure(spec -> spec.sslContext(sslContext));
        }
        return tcpServer
                .doOnChannelInit((connection, channel, remoteAddress) ->
                        installCodec(channel, maxPayloadSize))
                .handle((inbound, outbound) -> {
                    Connection[] connectionHolder = new Connection[1];
                    inbound.withConnection(connection -> connectionHolder[0] = connection);
                    MqttClientConnection clientConnection = new MqttClientConnection(
                            connectionHolder[0], registry, brokerService, properties, nodeId);
                    return clientConnection.run(inbound, outbound);
                })
                .bindNow();
    }

    /***
    * 安装 MQTT 编解码器：TLS 连接必须排在 SslHandler 之后，明文连接放在管道最前。
    * @author wcdk
    * @param channel 目标连接
    * @param maxPayloadSize 单条消息最大负载字节数
    ***/
    private void installCodec(Channel channel, int maxPayloadSize) {
        ChannelPipeline pipeline = channel.pipeline();
        SslHandler sslHandler = pipeline.get(SslHandler.class);
        if (sslHandler != null) {
            String sslName = pipeline.context(sslHandler).name();
            pipeline.addAfter(sslName, "mqttDecoder", new MqttDecoder(maxPayloadSize));
            pipeline.addAfter(sslName, "mqttEncoder", MqttEncoder.INSTANCE);
            return;
        }
        // 编解码器放在管道最前，抢在 Reactor Netty 入站桥接之前拦截字节流
        pipeline.addFirst("mqttDecoder", new MqttDecoder(maxPayloadSize));
        pipeline.addFirst("mqttEncoder", MqttEncoder.INSTANCE);
    }

    /***
    * 加载接入端 TLS 上下文，证书或私钥缺失时启动失败，避免误以明文对外服务。
    * @author wcdk
    * @return TLS 上下文
    ***/
    private SslContext buildTlsContext() {
        File certFile = requireTlsFile(properties.getBroker().getTlsCertPath(), "tls-cert-path");
        File keyFile = requireTlsFile(properties.getBroker().getTlsKeyPath(), "tls-key-path");
        try {
            return SslContextBuilder.forServer(certFile, keyFile).build();
        } catch (Exception ex) {
            throw new IllegalStateException("MQTT 接入端 TLS 上下文初始化失败：" + ex.getMessage(), ex);
        }
    }

    private File requireTlsFile(String path, String name) {
        if (path == null || path.isBlank()) {
            throw new IllegalStateException("MQTT 接入端已启用 TLS，但未配置 wcdk.mqtt.broker." + name);
        }
        File file = new File(path);
        if (!file.isFile()) {
            throw new IllegalStateException("MQTT 接入端 TLS 文件不存在：" + path);
        }
        return file;
    }

    /***
    * 停止 MQTT 服务端并释放端口。
    * @author wcdk
    ***/
    @Override
    public void stop() {
        running = false;
        reactor.netty.DisposableServer currentTls = tlsServer;
        if (currentTls != null) {
            currentTls.disposeNow();
            tlsServer = null;
        }
        reactor.netty.DisposableServer current = server;
        if (current != null) {
            current.disposeNow();
            server = null;
            log.info("MQTT Broker 已停止");
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /***
    * 返回实际监听端口，配置为 0 时用于测试动态端口。
    * @author wcdk
    * @return 监听端口
    ***/
    public int port() {
        reactor.netty.DisposableServer current = server;
        return current == null ? properties.getBroker().getPort() : current.port();
    }
}
