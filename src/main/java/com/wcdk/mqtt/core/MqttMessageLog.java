package com.wcdk.mqtt.core;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;

/***
* 最近日志消息的环形缓冲，供管理接口查询与展示。
* 写入路径只保存消息引用与时间戳，UTF-8 校验与字符串编码延迟到查询时执行，
* 避免每条发布都在热路径上做全量负载解码与全局加锁。
* @author wcdk
***/
public class MqttMessageLog implements MqttPublishListener {

    private static final int DEFAULT_CAPACITY = 500;

    private final int capacity;
    /** 无锁双端队列：写入只做原子追加，裁剪按最旧消息淘汰 */
    private final ConcurrentLinkedDeque<StoredMessage> messages = new ConcurrentLinkedDeque<>();
    /** 队列元素计数，避免 ConcurrentLinkedDeque.size() 的 O(n) 遍历 */
    private final AtomicInteger size = new AtomicInteger();

    public MqttMessageLog() {
        this(DEFAULT_CAPACITY);
    }

    public MqttMessageLog(int capacity) {
        this.capacity = Math.max(1, capacity);
    }

    /***
    * 记录一条已投递的消息及其命中的订阅过滤器。
    * @author wcdk
    * @param message 消息
    * @param matchedSubscriptions 命中的订阅过滤器
    ***/
    @Override
    public void onPublish(MqttBrokerMessage message, List<String> matchedSubscriptions) {
        append(message, matchedSubscriptions);
    }

    /***
    * 记录一条已投递的消息及其命中的订阅过滤器。
    * 仅保存消息引用与元数据，负载在查询时再解码，写路径保持 O(1) 且无全局锁。
    * @author wcdk
    * @param message 消息
    * @param matchedSubscriptions 命中的订阅过滤器
    ***/
    public void append(MqttBrokerMessage message, List<String> matchedSubscriptions) {
        if (message == null) {
            return;
        }
        messages.addLast(new StoredMessage(message,
                matchedSubscriptions == null ? List.of() : List.copyOf(matchedSubscriptions),
                System.currentTimeMillis()));
        int depth = size.incrementAndGet();
        while (depth > capacity) {
            if (messages.pollFirst() == null) {
                // 并发裁剪已移除队首，回收本次计数即可
                size.decrementAndGet();
                break;
            }
            depth = size.decrementAndGet();
        }
    }

    /***
    * 判断负载能否作为可读文本展示：UTF-8 严格解码成功且不含不可见控制字符。
    * 二进制负载改用 Base64 展示，避免控制字符污染管理台。
    * @author wcdk
    * @param payload 负载字节
    * @return 可作为文本展示返回 true
    ***/
    private static boolean isPrintableUtf8(byte[] payload) {
        String text;
        try {
            text = java.nio.charset.StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .decode(java.nio.ByteBuffer.wrap(payload))
                    .toString();
        } catch (java.nio.charset.CharacterCodingException ex) {
            return false;
        }
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isISOControl(c) && c != '\n' && c != '\r' && c != '\t') {
                return false;
            }
        }
        return true;
    }

    /***
    * 按条件分页查询消息。
    * @author wcdk
    * @param topicFilter 主题过滤器，可为空
    * @param qos QoS 过滤，可为空
    * @param from 起始时间，可为空
    * @param to 结束时间，可为空
    * @param limit 最大返回条数
    * @return 按时间倒序排列的消息列表
    ***/
    public List<LoggedMessage> query(String topicFilter, Integer qos, Instant from, Instant to, int limit) {
        int resultLimit = Math.max(1, Math.min(limit, capacity));
        // 查询窗口有界（最多 capacity 条），复制与解码在写路径之外执行
        int estimate = Math.min(capacity + 8, Math.max(1, size.get() + 8));
        List<LoggedMessage> snapshot = new ArrayList<>(estimate);
        for (StoredMessage stored : messages) {
            if (!matches(stored, topicFilter, qos, from, to)) {
                continue;
            }
            snapshot.add(stored.toLoggedMessage());
        }
        return snapshot.stream()
                .sorted(Comparator.comparing(LoggedMessage::receivedAt).reversed())
                .limit(resultLimit)
                .toList();
    }

    /***
    * 按消息 ID 批量删除。
    * @author wcdk
    * @param ids 消息 ID 列表
    * @return 删除条数
    ***/
    public int removeByIds(List<String> ids) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        Set<String> idSet = new LinkedHashSet<>(ids);
        int removed = 0;
        for (Iterator<StoredMessage> iterator = messages.iterator(); iterator.hasNext(); ) {
            if (idSet.contains(iterator.next().message().messageId())) {
                iterator.remove();
                removed++;
            }
        }
        if (removed > 0) {
            size.addAndGet(-removed);
        }
        return removed;
    }

    /***
    * 按条件批量删除。
    * @author wcdk
    * @param topicFilter 主题过滤器，可为空
    * @param qos QoS 过滤，可为空
    * @param from 起始时间，可为空
    * @param to 结束时间，可为空
    * @return 删除条数
    ***/
    public int removeByCondition(String topicFilter, Integer qos, Instant from, Instant to) {
        int removed = 0;
        for (Iterator<StoredMessage> iterator = messages.iterator(); iterator.hasNext(); ) {
            if (matches(iterator.next(), topicFilter, qos, from, to)) {
                iterator.remove();
                removed++;
            }
        }
        if (removed > 0) {
            size.addAndGet(-removed);
        }
        return removed;
    }

    /***
    * 清空全部消息。
    * @author wcdk
    ***/
    public void clear() {
        messages.clear();
        size.set(0);
    }

    public int size() {
        return Math.max(0, size.get());
    }

    public int capacity() {
        return capacity;
    }

    private boolean matches(StoredMessage stored, String topicFilter, Integer qos, Instant from, Instant to) {
        MqttBrokerMessage message = stored.message();
        if (topicFilter != null && !topicFilter.isBlank()
                && !MqttTopicMatcher.matches(topicFilter, message.topic())) {
            return false;
        }
        if (qos != null && message.qos() != qos) {
            return false;
        }
        if (from != null && stored.receivedAtMillis() < from.toEpochMilli()) {
            return false;
        }
        return to == null || stored.receivedAtMillis() <= to.toEpochMilli();
    }

    /***
    * 日志条目内部存储：保留原始消息引用，避免写路径复制负载。
    * @author wcdk
    * @param message 消息
    * @param matchedSubscriptions 命中的订阅过滤器
    * @param receivedAtMillis 接收时间毫秒
    ***/
    private record StoredMessage(MqttBrokerMessage message,
                                 List<String> matchedSubscriptions,
                                 long receivedAtMillis) {

        /***
        * 查询时构造对外视图，文本/二进制判定与编码仅在需要展示时执行。
        * @author wcdk
        * @return 消息视图
        ***/
        private LoggedMessage toLoggedMessage() {
            byte[] payload = message.payload();
            boolean binary = payload != null && !isPrintableUtf8(payload);
            String payloadText = binary
                    ? java.util.Base64.getEncoder().encodeToString(payload)
                    : new String(payload == null ? new byte[0] : payload,
                            java.nio.charset.StandardCharsets.UTF_8);
            return new LoggedMessage(
                    message.messageId(),
                    message.topic(),
                    payloadText,
                    binary,
                    message.qos(),
                    message.retained(),
                    matchedSubscriptions,
                    Instant.ofEpochMilli(receivedAtMillis));
        }
    }

    /***
    * 管理接口返回的消息视图。
    * @author wcdk
    * @param id 消息 ID
    * @param topic 主题
    * @param payload 负载文本，二进制负载为 Base64 编码
    * @param binary 是否为 Base64 编码的二进制负载
    * @param qos QoS
    * @param retained 是否保留消息
    * @param matchedSubscriptions 命中的订阅过滤器
    * @param receivedAt 接收时间
    ***/
    public record LoggedMessage(
            String id,
            String topic,
            String payload,
            boolean binary,
            int qos,
            boolean retained,
            List<String> matchedSubscriptions,
            Instant receivedAt) {
    }
}
