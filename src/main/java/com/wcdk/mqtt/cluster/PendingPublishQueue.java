package com.wcdk.mqtt.cluster;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;

import com.wcdk.mqtt.core.MqttBrokerMessage;

/***
* 跨节点补发缓冲队列：同时按条数与估算字节数限制，
* 避免单个节点长时间断连时按负载大小无限占用堆内存。
* @author wcdk
***/
final class PendingPublishQueue {

    /** 消息在事件帧中的固定编码开销估算（字段名、分隔符等） */
    private static final int MESSAGE_OVERHEAD_BYTES = 64;

    private final ArrayDeque<MqttBrokerMessage> messages = new ArrayDeque<>();
    private final int maxMessages;
    private final long maxBytes;
    private long bytes;

    PendingPublishQueue(int maxMessages, long maxBytes) {
        this.maxMessages = Math.max(1, maxMessages);
        this.maxBytes = Math.max(1024L, maxBytes);
    }

    /***
    * 入队；超出条数或字节上限时丢弃最旧消息。
    * 始终保留最新一条，避免单条超大负载把整个队列清空。
    * @author wcdk
    * @param message 发布消息
    * @return 本次丢弃的消息数
    ***/
    synchronized int offer(MqttBrokerMessage message) {
        messages.addLast(message);
        bytes += estimateBytes(message);
        int dropped = 0;
        while (messages.size() > 1 && (messages.size() > maxMessages || bytes > maxBytes)) {
            MqttBrokerMessage removed = messages.pollFirst();
            if (removed == null) {
                break;
            }
            bytes -= estimateBytes(removed);
            dropped++;
        }
        return dropped;
    }

    /***
    * 查看队首消息，队列为空返回 null。
    * @author wcdk
    * @return 队首消息
    ***/
    synchronized MqttBrokerMessage peekFirst() {
        return messages.peekFirst();
    }

    /***
    * 移除队首消息并同步扣减字节计数。
    * @author wcdk
    ***/
    synchronized void pollFirst() {
        MqttBrokerMessage removed = messages.pollFirst();
        if (removed != null) {
            bytes -= estimateBytes(removed);
        }
    }

    synchronized boolean isEmpty() {
        return messages.isEmpty();
    }

    synchronized int size() {
        return messages.size();
    }

    synchronized long bytes() {
        return bytes;
    }

    /***
    * 估算消息在集群帧中的字节数：主题 + Base64 放大后的负载 + 固定开销。
    * @author wcdk
    * @param message 消息
    * @return 估算字节数
    ***/
    static int estimateBytes(MqttBrokerMessage message) {
        int topicBytes = message.topic() == null ? 0 : message.topic().getBytes(StandardCharsets.UTF_8).length;
        int payloadBytes = message.payload() == null ? 0 : message.payload().length;
        // Base64 编码约放大 4/3，按编码后长度计账，避免按原始负载低估内存
        int encodedPayload = ((payloadBytes + 2) / 3) * 4;
        return MESSAGE_OVERHEAD_BYTES + topicBytes + encodedPayload;
    }
}
