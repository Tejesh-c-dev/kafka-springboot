package net.javaguides.springboot;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.event.ContainerStoppedEvent;
import org.springframework.kafka.event.ConsumerStartedEvent;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(OutputCaptureExtension.class)
class KafkaListenerMonitorTest {
    private final ConsumerMetrics metrics = new ConsumerMetrics(new SimpleMeterRegistry());

    @Test
    void logsStartupOnlyForRunningSource(CapturedOutput output) {
        var source = mock(MessageListenerContainer.class);
        var parent = mock(MessageListenerContainer.class);
        when(source.isRunning()).thenReturn(false, true);
        when(source.getListenerId()).thenReturn("wiki-test");
        when(source.getGroupId()).thenReturn("wiki-group");
        var event = new ConsumerStartedEvent(source, parent);
        var monitor = new KafkaListenerMonitor(metrics);
        monitor.onStarted(event);
        assertThat(output.getAll()).doesNotContain("KAFKA_LISTENER_STARTED");
        monitor.onStarted(event);
        assertThat(output.getAll()).containsOnlyOnce("KAFKA_LISTENER_STARTED")
                .containsPattern("INFO.*KAFKA_LISTENER_STARTED listener=wiki-test group=wiki-group");
    }

    @Test
    void alertsOnlyOnAbnormalStops(CapturedOutput output) {
        var container = mock(MessageListenerContainer.class);
        when(container.getGroupId()).thenReturn("wiki-group");
        when(container.getListenerId()).thenReturn("wiki-test");
        when(container.isInExpectedState()).thenReturn(true, false);
        var event = new ContainerStoppedEvent(container, container);
        var monitor = new KafkaListenerMonitor(metrics);
        monitor.onStopped(event);
        assertThat(metrics.listenerStops.count()).isZero();
        assertThat(output.getAll()).doesNotContain("KAFKA_LISTENER_STOPPED");
        monitor.onStopped(event);
        assertThat(metrics.listenerStops.count()).isEqualTo(1);
        assertThat(output.getAll()).containsOnlyOnce("KAFKA_LISTENER_STOPPED")
                .containsPattern("ERROR.*KAFKA_LISTENER_STOPPED listener=wiki-test group=wiki-group");
    }

    @Test
    void logsOnlyFailedRecordCoordinatesAndType(CapturedOutput output) {
        var container = mock(MessageListenerContainer.class);
        when(container.getGroupId()).thenReturn("wiki-group");
        when(container.getListenerId()).thenReturn("wiki-test");
        var handler = new KafkaErrorHandlerConfig().kafkaErrorHandler(metrics);
        var failure = new ListenerExecutionFailedException("failed", new DataIntegrityViolationException("SECRET"));
        var record = new ConsumerRecord<>("wiki", 3, 17L, "SECRET", "SECRET");
        assertThatThrownBy(() -> handler.handleRemaining(failure, List.of(record), null, container))
                .hasCause(failure);
        assertThat(output.getAll()).containsOnlyOnce("KAFKA_LISTENER_FAILURE")
                .containsPattern("ERROR.*KAFKA_LISTENER_FAILURE").contains("listener=wiki-test", "group=wiki-group", "topic=wiki",
                "partition=3", "offset=17", "category=database", "DataIntegrityViolationException")
                .doesNotContain("SECRET");
    }

    @Test
    void noInventedCoordinatesWhenPollFails(CapturedOutput output) {
        var handler = new KafkaErrorHandlerConfig().kafkaErrorHandler(metrics);
        var container = mock(MessageListenerContainer.class);
        var failure = new IllegalStateException("SECRET");
        assertThatThrownBy(() -> handler.handleOtherException(failure, null, container, false)).hasCause(failure);
        assertThat(output.getAll()).contains("category=consumer", "IllegalStateException")
                .doesNotContain("SECRET", "offset=", "partition=", "topic=");
    }
}
