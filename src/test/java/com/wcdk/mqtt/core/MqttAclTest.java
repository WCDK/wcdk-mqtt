package com.wcdk.mqtt.core;

import java.util.List;

import com.wcdk.mqtt.config.MqttProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* ACL 主题覆盖测试：通配规则不得越过 MQTT 的 $ 系统主题隔离。
* @author wcdk
***/
class MqttAclTest {

    /***
    * 根通配 "#" 只覆盖普通主题，不能授权 $SYS 订阅；显式 $SYS 规则才可授权。
    * @author wcdk
    ***/
    @Test
    void rootWildcardShouldNotCoverSystemTopics() {
        MqttProperties properties = denyByDefault();
        properties.getAcl().setRules(List.of(rule(MqttProperties.Policy.ALLOW, "user", "#")));
        MqttAcl acl = new MqttAcl(properties);

        assertThat(acl.canSubscribe("user", "client-1", "plain/#")).isTrue();
        assertThat(acl.canSubscribe("user", "client-1", "#")).isTrue();
        assertThat(acl.canSubscribe("user", "client-1", "$SYS/#")).isFalse();
        assertThat(acl.canPublish("user", "client-1", "$SYS/broker/uptime")).isFalse();

        properties.getAcl().setRules(List.of(
                rule(MqttProperties.Policy.ALLOW, "user", "#"),
                rule(MqttProperties.Policy.ALLOW, "user", "$SYS/#")));
        MqttAcl withSystemRule = new MqttAcl(properties);
        assertThat(withSystemRule.canSubscribe("user", "client-1", "$SYS/#")).isTrue();
        assertThat(withSystemRule.canPublish("user", "client-1", "$SYS/broker/uptime")).isTrue();
    }

    private static MqttProperties denyByDefault() {
        MqttProperties properties = new MqttProperties();
        properties.getAcl().setEnabled(true);
        properties.getAcl().setDefaultPolicy(MqttProperties.Policy.DENY);
        return properties;
    }

    private static MqttProperties.AclRule rule(MqttProperties.Policy policy, String username, String filter) {
        MqttProperties.AclRule rule = new MqttProperties.AclRule();
        rule.setPolicy(policy);
        rule.setUsernames(List.of(username));
        rule.setTopicFilters(List.of(filter));
        return rule;
    }
}
