package net.javaguides.springboot;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.event.ContainerStoppedEvent;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(OutputCaptureExtension.class)
class KafkaListenerMonitorTest {
    @Test
    void alertsOnlyOnAbnormalStops(CapturedOutput output) {
        var container = mock(MessageListenerContainer.class);
        when(container.getGroupId()).thenReturn("wiki-group");
        when(container.getListenerId()).thenReturn("wiki-test");
        when(container.isInExpectedState()).thenReturn(true, false);
        var event = new ContainerStoppedEvent(container, container);
        var monitor = new KafkaListenerMonitor();
        monitor.onStopped(event);
        assertThat(output.getAll()).doesNotContain("KAFKA_LISTENER_STOPPED");
        monitor.onStopped(event);
        assertThat(output.getAll()).contains("ERROR", "KAFKA_LISTENER_STOPPED", "wiki-test", "group=wiki-group");
    }

    @Test
    void logsOnlyFailedRecordCoordinatesAndType(CapturedOutput output) {
        var container = mock(MessageListenerContainer.class);
        when(container.getGroupId()).thenReturn("wiki-group");
        when(container.getListenerId()).thenReturn("wiki-test");
        var handler = new KafkaErrorHandlerConfig().kafkaErrorHandler();
        var failure = new ListenerExecutionFailedException("failed", new DataIntegrityViolationException("SECRET"));
        var record = new ConsumerRecord<>("wiki", 3, 17L, "SECRET", "SECRET");
        assertThatThrownBy(() -> handler.handleRemaining(failure, List.of(record), null, container))
                .hasCause(failure);
        assertThat(output.getAll()).contains("listener=wiki-test", "group=wiki-group", "topic=wiki",
                "partition=3", "offset=17", "category=database", "DataIntegrityViolationException")
                .doesNotContain("SECRET");
    }

    @Test
    void noInventedCoordinatesWhenPollFails(CapturedOutput output) {
        var handler = new KafkaErrorHandlerConfig().kafkaErrorHandler();
        var container = mock(MessageListenerContainer.class);
        var failure = new IllegalStateException("SECRET");
        assertThatThrownBy(() -> handler.handleOtherException(failure, null, container, false)).hasCause(failure);
        assertThat(output.getAll()).contains("category=consumer", "IllegalStateException")
                .doesNotContain("SECRET", "offset=", "partition=", "topic=");
    }
}
