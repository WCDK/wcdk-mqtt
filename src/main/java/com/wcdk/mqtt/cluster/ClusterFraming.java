package com.wcdk.mqtt.cluster;

import com.wcdk.mqtt.config.MqttProperties;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.LineBasedFrameDecoder;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.ssl.SslHandler;

/***
* 集群通道分帧工具：把换行分帧解码器插到 TLS 处理器之后、Reactor 桥接处理器之前。
* <p>
* Reactor Netty 的桥接处理器先于 doOnChannelInit 加入管道，直接 addLast 会使解码器排在桥接之后，
* 入站字节已被转成字符串，分帧不再生效；而 addFirst 在启用 TLS 时又会排在 SslHandler 之前，
* 把加密字节当成文本切分。因此需要按管道中是否存在 SslHandler 选择插入位置。
* </p>
*
* @author wcdk
***/
final class ClusterFraming {

    private static final String DECODER_NAME = "lineDecoder";

    private ClusterFraming() {
    }

    /***
    * 计算集群单帧长度上限。
    * 显式配置优先；未配置时按“最坏单会话快照”推算：离线队列 + 在途队列全部为最大负载，
    * 经 Base64 放大 4/3 后再预留 1 MiB 给 JSON 字段名与转义。
    * @author wcdk
    * @param properties 配置
    * @return 单帧长度上限
    ***/
    static int resolveMaxFrameLength(MqttProperties properties) {
        int configured = properties.getCluster().getMaxFrameBytes();
        if (configured > 0) {
            return Math.max(64 * 1024, configured);
        }
        int maxPayload = Math.max(1024, properties.getBroker().getMaxPayloadSize());
        int messages = Math.max(1, properties.getBroker().getMaxOfflineMessages())
                + Math.max(1, properties.getBroker().getMaxInflightMessages()) + 8;
        long worstSnapshot = (long) maxPayload * 4 / 3 * messages + 1024L * 1024;
        long bounded = Math.max(1024L * 1024, Math.min(Integer.MAX_VALUE - 8L, worstSnapshot));
        return (int) bounded;
    }

    /***
    * 安装换行分帧解码器。
    * @author wcdk
    * @param channel 目标连接
    * @param maxFrameLength 单帧最大字节数
    ***/
    static void addLineDecoder(Channel channel, int maxFrameLength) {
        addLineDecoder(channel, maxFrameLength, null);
    }

    /***
    * 安装换行分帧解码器，并在超帧时回调计数后断开连接。
    * @author wcdk
    * @param channel 目标连接
    * @param maxFrameLength 单帧最大字节数
    * @param onOversizedFrame 超帧回调，可为 null
    ***/
    static void addLineDecoder(Channel channel, int maxFrameLength, Runnable onOversizedFrame) {
        ChannelPipeline pipeline = channel.pipeline();
        if (pipeline.get(DECODER_NAME) != null) {
            return;
        }
        LineBasedFrameDecoder decoder = new LineBasedFrameDecoder(maxFrameLength);
        SslHandler sslHandler = pipeline.get(SslHandler.class);
        ChannelHandlerContext sslContext = sslHandler == null ? null : pipeline.context(sslHandler);
        if (sslContext != null) {
            pipeline.addAfter(sslContext.name(), DECODER_NAME, decoder);
        } else {
            pipeline.addFirst(DECODER_NAME, decoder);
        }
        if (onOversizedFrame != null) {
            // 超帧异常默认会静默断链：在解码器之后拦截计数告警，再继续上抛关闭连接
            pipeline.addAfter(DECODER_NAME, DECODER_NAME + "-guard", new ChannelInboundHandlerAdapter() {
                @Override
                public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                    if (cause instanceof TooLongFrameException) {
                        onOversizedFrame.run();
                    }
                    ctx.fireExceptionCaught(cause);
                }
            });
        }
    }
}
