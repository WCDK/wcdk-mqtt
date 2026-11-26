package com.wcdk.mqtt.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.wcdk.mqtt.cluster.BrokerJournal;
import com.wcdk.mqtt.config.MqttProperties;
import com.wcdk.mqtt.core.MqttBrokerMessage;
import com.wcdk.mqtt.core.MqttMessageLog;
import com.wcdk.mqtt.core.MqttSessionRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/***
* 发布服务异步持久化测试：验证落盘前不阻塞调用方、完成后才投递、失败时拒绝确认。
* @author wcdk
***/
class MqttBrokerServiceTest {

    private MqttSessionRegistry registry;
    private BrokerJournal journal;
    private MqttBrokerService service;
    private MqttBrokerMessage message;

    @BeforeEach
    void setUp() {
        MqttProperties properties = new MqttProperties();
        properties.getPersistence().setFlushTimeoutMillis(2000);

        registry = mock(MqttSessionRegistry.class);
        journal = mock(BrokerJournal.class);
        @SuppressWarnings("unchecked")
        ObjectProvider<BrokerJournal> journalProvider = mock(ObjectProvider.class);
        @SuppressWarnings("unchecked")
        ObjectProvider<com.wcdk.mqtt.cluster.MqttClusterManager> clusterProvider = mock(ObjectProvider.class);
        when(journalProvider.getIfAvailable()).thenReturn(journal);
        when(clusterProvider.getIfAvailable()).thenReturn(null);
        when(journal.isRunning()).thenReturn(true);
        when(journal.isFailed()).thenReturn(false);

        service = new MqttBrokerService(properties, registry, mock(MqttMessageLog.class),
                clusterProvider, journalProvider);
        message = new MqttBrokerMessage(null, "async/publish",
                "x".getBytes(StandardCharsets.UTF_8), 1, false);
    }

    @AfterEach
    void tearDown() {
        service.shutdown();
    }

    /***
    * 日志未刷盘时调用立即返回且不投递，刷盘完成后才投递并完成 future。
    * @author wcdk
    ***/
    @Test
    void publishAsyncShouldNotBlockAndDeliverAfterJournalCommit() throws Exception {
        CompletableFuture<Void> journalFuture = new CompletableFuture<>();
        when(journal.appendMessageAsync(any())).thenReturn(journalFuture);

        CompletableFuture<Boolean> result = service.publishAsync(message);

        assertThat(result.isDone()).isFalse();
        verify(registry, never()).deliver(any());

        journalFuture.complete(null);

        assertThat(result.get(2, TimeUnit.SECONDS)).isTrue();
        verify(registry).deliver(message);
    }

    /***
    * 日志刷盘失败时不投递，future 返回 false 以便协议层拒绝确认。
    * @author wcdk
    ***/
    @Test
    void publishAsyncShouldRejectWhenJournalFails() throws Exception {
        CompletableFuture<Void> journalFuture = new CompletableFuture<>();
        when(journal.appendMessageAsync(any())).thenReturn(journalFuture);

        CompletableFuture<Boolean> result = service.publishAsync(message);
        journalFuture.completeExceptionally(new IOException("disk full"));

        assertThat(result.get(2, TimeUnit.SECONDS)).isFalse();
        verify(registry, never()).deliver(any());
    }

    /***
    * 未启用持久化时保持同步投递语义，future 立即完成并已投递。
    * @author wcdk
    ***/
    @Test
    void publishAsyncShouldDeliverImmediatelyWithoutJournal() {
        when(journal.isRunning()).thenReturn(false);

        CompletableFuture<Boolean> result = service.publishAsync(message);

        assertThat(result.isDone()).isTrue();
        assertThat(result.join()).isTrue();
        verify(registry).deliver(message);
        verify(journal, never()).appendMessageAsync(any());
    }
}
