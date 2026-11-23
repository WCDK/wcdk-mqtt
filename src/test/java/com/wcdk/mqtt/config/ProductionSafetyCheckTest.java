package com.wcdk.mqtt.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 生产环境安全自检测试：默认宽松配置必须被全部识别，合规配置不得误报。
* @author wcdk
***/
class ProductionSafetyCheckTest {

    /***
    * 默认配置（匿名、默认账号、ACL 关闭）应产生完整问题清单。
    * @author wcdk
    ***/
    @Test
    void defaultConfigurationShouldBeRejected() {
        MqttProperties properties = new MqttProperties();

        assertThat(ProductionSafetyCheck.violations(properties))
                .anyMatch(message -> message.contains("匿名"))
                .anyMatch(message -> message.contains("MQTT 接入账号"))
                .anyMatch(message -> message.contains("默认控制台账号"))
                .anyMatch(message -> message.contains("访问控制"))
                .anyMatch(message -> message.contains("默认策略"));
    }

    /***
    * 显式配置认证、控制台账号与默认拒绝 ACL 后应通过校验。
    * @author wcdk
    ***/
    @Test
    void hardenedConfigurationShouldPass() {
        MqttProperties properties = new MqttProperties();
        properties.getSecurity().setAnonymous(false);
        properties.getSecurity().setUsername("telemetry");
        properties.getSecurity().setPassword("secret-value");
        properties.getSecurity().setConsoleUsername("operator");
        properties.getSecurity().setConsolePassword("console-secret");
        properties.getAcl().setEnabled(true);
        properties.getAcl().setDefaultPolicy(MqttProperties.Policy.DENY);

        assertThat(ProductionSafetyCheck.violations(properties)).isEmpty();
    }

    /***
    * 集群关闭认证时必须阻断启动。
    * @author wcdk
    ***/
    @Test
    void clusterWithoutAuthShouldBeRejected() {
        MqttProperties properties = hardened();
        properties.getCluster().setEnabled(true);
        properties.getCluster().setRequireAuth(false);

        assertThat(ProductionSafetyCheck.violations(properties))
                .anyMatch(message -> message.contains("集群已启用时必须开启认证"));
    }

    /***
    * 未启用接入端 TLS 只提示不阻断，启用集群未开 TLS 同样只提示。
    * @author wcdk
    ***/
    @Test
    void missingTlsShouldOnlyWarn() {
        MqttProperties properties = hardened();
        properties.getCluster().setEnabled(true);

        assertThat(ProductionSafetyCheck.violations(properties)).isEmpty();
        assertThat(ProductionSafetyCheck.warnings(properties))
                .anyMatch(message -> message.contains("MQTT 明文端口未启用 TLS"))
                .anyMatch(message -> message.contains("集群通道未启用 TLS"));
    }

    private MqttProperties hardened() {
        MqttProperties properties = new MqttProperties();
        properties.getSecurity().setAnonymous(false);
        properties.getSecurity().setUsername("telemetry");
        properties.getSecurity().setPassword("secret-value");
        properties.getSecurity().setConsoleUsername("operator");
        properties.getSecurity().setConsolePassword("console-secret");
        properties.getAcl().setEnabled(true);
        properties.getAcl().setDefaultPolicy(MqttProperties.Policy.DENY);
        return properties;
    }
}
