package com.wcdk.mqtt.cluster;

import com.wcdk.mqtt.config.MqttProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/***
* 集群分帧与全量同步分批测试：帧上限需覆盖最坏单会话快照，批次需按字节预算提前切分。
* @author wcdk
***/
class ClusterFramingTest {

    /***
    * 自动帧上限必须覆盖“离线队列 + 在途队列全部为最大负载”的单会话快照。
    * @author wcdk
    ***/
    @Test
    void autoFrameLengthShouldCoverWorstCaseSnapshot() {
        MqttProperties properties = new MqttProperties();
        properties.getBroker().setMaxPayloadSize(64 * 1024);
        properties.getBroker().setMaxOfflineMessages(100);
        properties.getBroker().setMaxInflightMessages(128);

        int frameLength = ClusterFraming.resolveMaxFrameLength(properties);

        // 100 条 64 KiB 离线消息经 Base64 编码后约 8.5 MiB，必须明显高于旧的 1 MiB 上限
        assertThat(frameLength).isGreaterThan(9 * 1024 * 1024);
    }

    /***
    * 显式配置帧上限时不再自动推算。
    * @author wcdk
    ***/
    @Test
    void explicitFrameLengthShouldOverrideAuto() {
        MqttProperties properties = new MqttProperties();
        properties.getCluster().setMaxFrameBytes(2 * 1024 * 1024);

        assertThat(ClusterFraming.resolveMaxFrameLength(properties)).isEqualTo(2 * 1024 * 1024);
    }

    /***
    * 负载上限增大时自动帧上限应同步增大。
    * @author wcdk
    ***/
    @Test
    void largerPayloadShouldRaiseAutoFrameLength() {
        MqttProperties small = new MqttProperties();
        small.getBroker().setMaxPayloadSize(8 * 1024);
        MqttProperties large = new MqttProperties();
        large.getBroker().setMaxPayloadSize(256 * 1024);

        assertThat(ClusterFraming.resolveMaxFrameLength(large))
                .isGreaterThan(ClusterFraming.resolveMaxFrameLength(small));
    }

    /***
    * 13 条 64 KiB 保留消息（Base64 后约 85 KiB/条）应在超过字节预算前切分，
    * 而不是凑满 100 条后一次性发出超限帧。
    * @author wcdk
    ***/
    @Test
    void retainedBatchShouldFlushByBytesBeforeCountLimit() {
        int budget = 512 * 1024;
        int itemBytes = 85 * 1024;

        int batchSize = 0;
        long batchBytes = 0;
        int batches = 1;
        for (int i = 0; i < 13; i++) {
            if (MqttClusterManager.shouldFlushBatch(batchSize, batchBytes, itemBytes, budget)) {
                batches++;
                batchSize = 0;
                batchBytes = 0;
            }
            batchSize++;
            batchBytes += itemBytes;
            assertThat(batchBytes).isLessThanOrEqualTo(budget);
        }

        // 512 KiB 预算下每批最多 6 条，13 条应拆成 3 帧
        assertThat(batches).isEqualTo(3);
    }

    /***
    * 单个超大项允许独占一帧，避免空批次反复触发切分而无法推进。
    * @author wcdk
    ***/
    @Test
    void oversizedItemShouldBeSentAloneEvenWhenAboveBudget() {
        assertThat(MqttClusterManager.shouldFlushBatch(0, 0, 2 * 1024 * 1024, 512 * 1024)).isFalse();
        assertThat(MqttClusterManager.shouldFlushBatch(1, 0, 2 * 1024 * 1024, 512 * 1024)).isTrue();
    }
}
