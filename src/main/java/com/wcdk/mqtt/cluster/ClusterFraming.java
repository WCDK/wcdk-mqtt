package com.wcdk.mqtt.cluster;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.LineBasedFrameDecoder;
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
    * 安装换行分帧解码器。
    * @author wcdk
    * @param channel 目标连接
    * @param maxFrameLength 单帧最大字节数
    ***/
    static void addLineDecoder(Channel channel, int maxFrameLength) {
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
    }
}
