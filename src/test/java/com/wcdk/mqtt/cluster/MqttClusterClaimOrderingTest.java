package com.wcdk.mqtt.cluster;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 会话归属声明版本裁决测试：覆盖迟到声明不踢新连接、更高版本正常接管、
* 旧节点无版本声明兼容，以及双节点同版本声明不出现互踢乒乓。
* @author wcdk
***/
class MqttClusterClaimOrderingTest {

    /***
    * 验证版本更旧的迟到声明被忽略，本地在线会话不被误踢。
    * @author wcdk
    ***/
    @Test
    void staleClaimShouldNotDisconnectNewerLocalSession() {
        boolean accept = MqttClusterManager.shouldAcceptClaim(true, 120L, "node-a", 100L, "node-b");

        assertThat(accept).isFalse();
    }

    /***
    * 验证版本更高的声明可以正常接管本地会话（在线与离线一致）。
    * @author wcdk
    ***/
    @Test
    void newerClaimShouldTakeOverLocalSession() {
        assertThat(MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 120L, "node-b")).isTrue();
        assertThat(MqttClusterManager.shouldAcceptClaim(false, 100L, "node-a", 120L, "node-b")).isTrue();
    }

    /***
    * 验证旧节点无版本声明的兼容语义：在线会话不让位，离线会话可被接管。
    * @author wcdk
    ***/
    @Test
    void legacyClaimShouldOnlyTakeOverOfflineSession() {
        assertThat(MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 0L, null)).isFalse();
        assertThat(MqttClusterManager.shouldAcceptClaim(false, 100L, "node-a", 0L, null)).isTrue();
    }

    /***
    * 验证同版本按节点 ID 字典序裁决：两个节点互发声明时恰好一方让位，不会互踢。
    * @author wcdk
    ***/
    @Test
    void equalVersionClaimsShouldConvergeWithoutPingPong() {
        // node-a 收到 node-b 的声明：node-b 较大，node-a 保留本地连接
        boolean acceptOnA = MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 100L, "node-b");
        // node-b 收到 node-a 的声明：node-a 较小，node-b 让位
        boolean acceptOnB = MqttClusterManager.shouldAcceptClaim(true, 100L, "node-b", 100L, "node-a");

        assertThat(acceptOnA).isFalse();
        assertThat(acceptOnB).isTrue();
        assertThat(acceptOnA).isNotEqualTo(acceptOnB);
    }

    /***
    * 验证同节点回声声明与缺失属主 ID 的声明被忽略，避免自我踢下线。
    * @author wcdk
    ***/
    @Test
    void selfOrAnonymousClaimShouldBeIgnored() {
        assertThat(MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 100L, "node-a")).isFalse();
        assertThat(MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 100L, null)).isFalse();
        assertThat(MqttClusterManager.shouldAcceptClaim(true, 100L, "node-a", 100L, " ")).isFalse();
    }
}
