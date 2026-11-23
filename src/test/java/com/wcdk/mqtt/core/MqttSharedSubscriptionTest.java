package com.wcdk.mqtt.core;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.wcdk.mqtt.config.MqttProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 共享订阅测试：同一组内每条消息只投给一个成员，并且集群路由能识别共享订阅的属主节点。
* @author wcdk
***/
class MqttSharedSubscriptionTest {

    /***
    * 三个本地共享订阅者各收到部分消息，总数与发布数相等且无重复。
    * @author wcdk
    ***/
    @Test
    void sharedGroupShouldDeliverEachMessageExactlyOnce() {
        MqttProperties properties = new MqttProperties();
        MqttSessionRegistry registry = newSessionRegistry(properties);
        List<MqttSession> members = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            MqttSession session = new MqttSession("member-" + i, false, "user", "node-1");
            registry.register(session);
            session.subscribe("$share/sensors/telemetry/#", 1);
            registry.notifySessionChanged(session);
            members.add(session);
        }

        for (int i = 0; i < 60; i++) {
            registry.deliver(message("telemetry/temp/" + i));
        }

        int total = 0;
        for (MqttSession member : members) {
            total += member.offlineQueueSnapshot().size();
        }
        assertThat(total).isEqualTo(60);
        List<String> messageIds = new ArrayList<>();
        for (MqttSession member : members) {
            member.offlineQueueSnapshot().forEach(message -> messageIds.add(message.messageId()));
        }
        assertThat(messageIds).doesNotHaveDuplicates();
    }

    /***
    * 普通订阅与共享订阅并存时，普通订阅者仍收到全部消息。
    * @author wcdk
    ***/
    @Test
    void normalSubscriberShouldStillReceiveAllMessages() {
        MqttProperties properties = new MqttProperties();
        MqttSessionRegistry registry = newSessionRegistry(properties);
        MqttSession shared = new MqttSession("shared-1", false, "user", "node-1");
        registry.register(shared);
        shared.subscribe("$share/sensors/telemetry/#", 1);
        registry.notifySessionChanged(shared);
        MqttSession normal = new MqttSession("normal-1", false, "user", "node-1");
        registry.register(normal);
        normal.subscribe("telemetry/#", 1);
        registry.notifySessionChanged(normal);

        for (int i = 0; i < 10; i++) {
            registry.deliver(message("telemetry/temp/" + i));
        }

        assertThat(normal.offlineQueueSnapshot()).hasSize(10);
        // 组内只有一个成员时它必然收到全部消息；关键是普通订阅不受共享选择影响
        assertThat(shared.offlineQueueSnapshot()).hasSize(10);
    }

    /***
    * 远端共享订阅快照应按真实过滤器登记转发目标节点。
    * @author wcdk
    ***/
    @Test
    void remoteSharedSubscriptionShouldRouteToOwnerNode() {
        MqttProperties properties = new MqttProperties();
        MqttSessionRegistry registry = newSessionRegistry(properties);
        MqttSession.SessionSnapshot snapshot = new MqttSession.SessionSnapshot();
        snapshot.setClientId("remote-shared");
        snapshot.setOwnerNodeId("node-2");
        snapshot.setOnline(true);
        snapshot.getSubscriptions().put("$share/sensors/telemetry/#", 1);
        registry.putRemoteSnapshot(snapshot);

        assertThat(registry.remoteTargetNodes("telemetry/temp/1")).contains("node-2");
    }

    /***
    * 共享订阅过滤器解析结果正确，普通过滤器返回 null。
    * @author wcdk
    ***/
    @Test
    void sharedFilterShouldBeParsed() {
        MqttTopicMatcher.SharedFilter parsed = MqttTopicMatcher.parseSharedFilter("$share/group/a/b/#");
        assertThat(parsed).isNotNull();
        assertThat(parsed.group()).isEqualTo("group");
        assertThat(parsed.topicFilter()).isEqualTo("a/b/#");
        assertThat(MqttTopicMatcher.parseSharedFilter("a/b/#")).isNull();
        assertThat(MqttTopicMatcher.parseSharedFilter("$share/group")).isNull();
    }

    private MqttSessionRegistry newSessionRegistry(MqttProperties properties) {
        return new MqttSessionRegistry(properties, new MqttAcl(properties), new MqttRetainedStore());
    }

    private MqttBrokerMessage message(String topic) {
        return new MqttBrokerMessage(null, topic, "value".getBytes(StandardCharsets.UTF_8), 1, false);
    }
}
