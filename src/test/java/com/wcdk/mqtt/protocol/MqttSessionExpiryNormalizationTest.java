package com.wcdk.mqtt.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* MQTT5 Session Expiry Interval 归一化测试：覆盖 0xFFFFFFFF（永不过期）的有符号解码边界。
* @author wcdk
***/
class MqttSessionExpiryNormalizationTest {

    /***
    * 验证 0xFFFFFFFF 按无符号还原为永不过期：Netty 解码结果是 -1，直接比较会误判为 0 秒。
    * @author wcdk
    ***/
    @Test
    void maxUnsignedValueShouldMeanNeverExpire() {
        assertThat(MqttClientConnection.normalizeSessionExpiry(-1)).isEqualTo(Long.MAX_VALUE);
        assertThat(MqttClientConnection.normalizeSessionExpiry(0xFFFF_FFFFL)).isEqualTo(Long.MAX_VALUE);
    }

    /***
    * 验证普通秒数原样保留，不做截断。
    * @author wcdk
    ***/
    @Test
    void normalSecondsShouldKeepValue() {
        assertThat(MqttClientConnection.normalizeSessionExpiry(0)).isZero();
        assertThat(MqttClientConnection.normalizeSessionExpiry(300)).isEqualTo(300);
        assertThat(MqttClientConnection.normalizeSessionExpiry(0x7FFF_FFFFL)).isEqualTo(0x7FFF_FFFFL);
    }
}
