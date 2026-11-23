package com.wcdk.mqtt.cluster;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttAcl;
import com.wcdk.mqtt.core.MqttBrokerMessage;
import com.wcdk.mqtt.core.MqttRetainedStore;
import com.wcdk.mqtt.core.MqttSession;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 本地状态日志测试：崩溃重启后恢复会话与已确认消息，快照压缩后仍能正确回放。
* @author wcdk
***/
class BrokerJournalTest {

    @TempDir
    Path directory;

    /***
    * QoS1 消息落盘后，新进程应恢复订阅会话并把消息重新放入离线队列。
    * @author wcdk
    ***/
    @Test
    void qos1MessageShouldSurviveRestartWithOfflineQueue() {
        MqttProperties properties = properties();
        MqttRetainedStore retainedStore = new MqttRetainedStore();
        MqttSessionRegistry registry = new MqttSessionRegistry(properties, new MqttAcl(properties), retainedStore);
        BrokerJournal journal = new BrokerJournal(properties, registry, retainedStore, new ObjectMapper());
        journal.start();
        MqttSession session = new MqttSession("device-1", false, "user", "node-1");
        registry.register(session);
        session.subscribe("telemetry/temp", 1);
        registry.notifySessionChanged(session);
        journal.appendMessage(new MqttBrokerMessage(null, "telemetry/temp",
                "24.5".getBytes(StandardCharsets.UTF_8), 1, false));
        journal.stop();

        MqttSessionRegistry recovered = new MqttSessionRegistry(properties, new MqttAcl(properties), retainedStore);
        BrokerJournal replayed = new BrokerJournal(properties, recovered, retainedStore, new ObjectMapper());
        replayed.start();
        try {
            MqttSession restored = recovered.findByClientId("device-1");
            assertThat(restored).isNotNull();
            assertThat(restored.isActive()).isFalse();
            assertThat(restored.subscriptionQos("telemetry/temp")).isEqualTo(1);
            assertThat(restored.offlineQueueSnapshot())
                    .extracting(MqttBrokerMessage::topic)
                    .containsExactly("telemetry/temp");
        } finally {
            replayed.stop();
        }
    }

    /***
    * 保留消息写入后应落盘，重启后仍可按主题查询到。
    * @author wcdk
    ***/
    @Test
    void retainedMessageShouldSurviveRestart() {
        MqttProperties properties = properties();
        MqttRetainedStore retainedStore = new MqttRetainedStore();
        MqttSessionRegistry registry = new MqttSessionRegistry(properties, new MqttAcl(properties), retainedStore);
        BrokerJournal journal = new BrokerJournal(properties, registry, retainedStore, new ObjectMapper());
        journal.start();
        retainedStore.store(new MqttBrokerMessage(null, "retained/config",
                "on".getBytes(StandardCharsets.UTF_8), 1, true));
        journal.stop();

        MqttRetainedStore recoveredStore = new MqttRetainedStore();
        MqttSessionRegistry recovered = new MqttSessionRegistry(properties, new MqttAcl(properties), recoveredStore);
        BrokerJournal replayed = new BrokerJournal(properties, recovered, recoveredStore, new ObjectMapper());
        replayed.start();
        try {
            assertThat(recoveredStore.findByFilter("retained/config"))
                    .extracting(MqttBrokerMessage::topic)
                    .containsExactly("retained/config");
        } finally {
            replayed.stop();
        }
    }

    /***
    * 压缩后日志被清空，新进程应从快照恢复会话状态而不是依赖旧日志。
    * @author wcdk
    ***/
    @Test
    void snapshotCompactionShouldPreserveState() {
        MqttProperties properties = properties();
        properties.getPersistence().setCompactThresholdBytes(1);
        MqttRetainedStore retainedStore = new MqttRetainedStore();
        MqttSessionRegistry registry = new MqttSessionRegistry(properties, new MqttAcl(properties), retainedStore);
        BrokerJournal journal = new BrokerJournal(properties, registry, retainedStore, new ObjectMapper());
        journal.start();
        MqttSession session = new MqttSession("device-2", false, "user", "node-1");
        registry.register(session);
        session.subscribe("telemetry/humidity", 1);
        registry.notifySessionChanged(session);
        journal.compactIfNeeded();
        journal.stop();

        MqttSessionRegistry recovered = new MqttSessionRegistry(properties, new MqttAcl(properties), retainedStore);
        BrokerJournal replayed = new BrokerJournal(properties, recovered, retainedStore, new ObjectMapper());
        replayed.start();
        try {
            MqttSession restored = recovered.findByClientId("device-2");
            assertThat(restored).isNotNull();
            assertThat(restored.subscriptionQos("telemetry/humidity")).isEqualTo(1);
        } finally {
            replayed.stop();
        }
    }

    private MqttProperties properties() {
        MqttProperties properties = new MqttProperties();
        properties.getPersistence().setPath(directory.resolve("journal").toString());
        return properties;
    }
}
