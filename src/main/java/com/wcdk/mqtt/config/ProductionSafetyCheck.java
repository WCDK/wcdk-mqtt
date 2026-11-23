package com.wcdk.mqtt.config;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

/***
* 生产环境启动自检：在 MQTT 服务端与集群启动前校验关键安全配置，
* 发现默认凭据、匿名接入、ACL 放行等高风险配置时直接拒绝启动。
* 仅在 {@code prod} profile 下生效，开发环境保持宽松默认值。
*
* @author wcdk
***/
@Component
public class ProductionSafetyCheck implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ProductionSafetyCheck.class);

    /** 默认控制台账号，与 SecurityConfiguration 的回退值保持一致 */
    private static final String DEFAULT_CONSOLE_USER = "admin";
    private static final String DEFAULT_CONSOLE_PASSWORD = "admin";

    private final MqttProperties properties;
    private final Environment environment;

    private volatile boolean running;

    public ProductionSafetyCheck(MqttProperties properties, Environment environment) {
        this.properties = properties;
        this.environment = environment;
    }

    /***
    * 自检必须在所有服务端启动之前完成，因此使用最小生命周期阶段。
    * @author wcdk
    * @return 生命周期阶段
    ***/
    @Override
    public int getPhase() {
        return Integer.MIN_VALUE;
    }

    /***
    * 校验生产环境安全配置，失败时抛出异常阻止应用启动。
    * @author wcdk
    ***/
    @Override
    public void start() {
        if (!environment.acceptsProfiles(Profiles.of("prod"))) {
            return;
        }
        List<String> violations = violations(properties);
        if (!violations.isEmpty()) {
            throw new IllegalStateException("生产环境安全检查未通过，已拒绝启动：\n- "
                    + String.join("\n- ", violations));
        }
        for (String warning : warnings(properties)) {
            log.warn("生产环境安全提示：{}", warning);
        }
        running = true;
        log.info("生产环境安全检查通过");
    }

    /***
    * 返回阻断启动的配置问题，供启动自检与单元测试复用。
    * @author wcdk
    * @param properties 配置
    * @return 问题列表，空表示通过
    ***/
    public static List<String> violations(MqttProperties properties) {
        List<String> violations = new ArrayList<>();
        MqttProperties.Security security = properties.getSecurity();
        if (security.isAnonymous()) {
            violations.add("禁止匿名接入：请设置 wcdk.mqtt.security.anonymous=false");
        }
        if (!StringUtils.hasText(security.getUsername()) || !StringUtils.hasText(security.getPassword())) {
            violations.add("必须配置 MQTT 接入账号：请设置 wcdk.mqtt.security.username/password");
        }
        String consoleUser = firstNonBlank(security.getConsoleUsername(), security.getUsername());
        String consolePassword = firstNonBlank(security.getConsolePassword(), security.getPassword());
        if (consoleUser == null || consolePassword == null
                || DEFAULT_CONSOLE_USER.equals(consoleUser) || DEFAULT_CONSOLE_PASSWORD.equals(consolePassword)) {
            violations.add("禁止使用默认控制台账号 admin/admin：请设置 "
                    + "wcdk.mqtt.security.console-username/console-password");
        }
        if (!properties.getAcl().isEnabled()) {
            violations.add("生产环境必须启用访问控制：请设置 wcdk.mqtt.acl.enabled=true");
        }
        if (properties.getAcl().getDefaultPolicy() == MqttProperties.Policy.ALLOW) {
            violations.add("ACL 默认策略必须为拒绝：请设置 wcdk.mqtt.acl.default-policy=deny，并按需添加放行规则");
        }
        MqttProperties.Cluster cluster = properties.getCluster();
        if (cluster.isEnabled() && !cluster.isRequireAuth()) {
            violations.add("集群已启用时必须开启认证：请设置 wcdk.mqtt.cluster.require-auth=true");
        }
        return violations;
    }

    /***
    * 返回不阻断启动但需要运维关注的风险项。
    * @author wcdk
    * @param properties 配置
    * @return 提示列表
    ***/
    public static List<String> warnings(MqttProperties properties) {
        List<String> warnings = new ArrayList<>();
        if (!properties.getBroker().isTlsEnabled()) {
            warnings.add("MQTT 明文端口未启用 TLS；如由反向代理终止 TLS 可忽略，否则请配置 broker.tls-enabled 与证书");
        }
        MqttProperties.Cluster cluster = properties.getCluster();
        if (cluster.isEnabled() && !cluster.isTlsEnabled()) {
            warnings.add("集群通道未启用 TLS 双向认证；请确认集群端口已由网络策略完全隔离");
        }
        return warnings;
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (StringUtils.hasText(value)) {
                return value.trim();
            }
        }
        return null;
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
