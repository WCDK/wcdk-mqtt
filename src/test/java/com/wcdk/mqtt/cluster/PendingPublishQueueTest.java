package com.wcdk.mqtt.cluster;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import com.wcdk.mqtt.core.MqttBrokerMessage;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 跨节点补发缓冲测试：条数与字节双上限裁剪、队首出队后的字节计数。
* @author wcdk
***/
class PendingPublishQueueTest {

    /***
    * 验证条数上限生效，超限时丢弃最旧消息并保留最新消息。
    * @author wcdk
    ***/
    @Test
    void shouldDropOldestWhenMessageLimitExceeded() {
        PendingPublishQueue queue = new PendingPublishQueue(3, 16 * 1024 * 1024);
        int dropped = 0;
        for (int i = 0; i < 5; i++) {
            dropped += queue.offer(message("topic/" + i, 16));
        }

        assertThat(dropped).isEqualTo(2);
        assertThat(queue.size()).isEqualTo(3);
        assertThat(queue.peekFirst().topic()).isEqualTo("topic/2");
    }

    /***
    * 验证字节上限生效，按 Base64 放大后的负载估算裁剪，字节计数不漂移。
    * @author wcdk
    ***/
    @Test
    void shouldDropOldestWhenByteLimitExceeded() {
        // 每条消息约 1.4 KiB，上限 4 KiB 只允许保留最近 2–3 条
        PendingPublishQueue queue = new PendingPublishQueue(1024, 4096);
        for (int i = 0; i < 10; i++) {
            queue.offer(message("big/" + i, 1000));
        }

        assertThat(queue.size()).isLessThan(10).isGreaterThan(0);
        assertThat(queue.bytes()).isLessThanOrEqualTo(4096);
        assertThat(queue.peekFirst().topic()).isEqualTo("big/8");
    }

    /***
    * 验证出队后字节计数同步扣减，最终归零。
    * @author wcdk
    ***/
    @Test
    void pollFirstShouldDecreaseByteCount() {
        PendingPublishQueue queue = new PendingPublishQueue(16, 1024 * 1024);
        queue.offer(message("a", 8));
        queue.offer(message("b", 8));
        long before = queue.bytes();
        assertThat(before).isPositive();

        queue.pollFirst();

        assertThat(queue.size()).isEqualTo(1);
        assertThat(queue.bytes()).isLessThan(before);

        queue.pollFirst();
        assertThat(queue.isEmpty()).isTrue();
        assertThat(queue.bytes()).isZero();
    }

    private static MqttBrokerMessage message(String topic, int payloadBytes) {
        byte[] payload = new byte[payloadBytes];
        Arrays.fill(payload, (byte) 'x');
        return new MqttBrokerMessage(null, topic, payload, 1, false);
    }
}
