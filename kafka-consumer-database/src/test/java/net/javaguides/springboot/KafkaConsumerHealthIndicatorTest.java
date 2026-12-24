package net.javaguides.springboot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class KafkaConsumerHealthIndicatorTest {
    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final KafkaConsumerHealthIndicator indicator = new KafkaConsumerHealthIndicator(registry, " ");

    @Test
    void tracksRegistrationAndNormalStopWithoutRequiringRecovery() {
        var listener = mock(MessageListenerContainer.class);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UNKNOWN);
        assertThat(indicator.health().getDetails()).containsEntry("state", "not-initialized");

        when(registry.getListenerContainers()).thenReturn(List.of(listener));
        when(listener.isInExpectedState()).thenReturn(true);
        when(listener.isRunning()).thenReturn(true);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(indicator.health().getDetails()).containsEntry("state", "running")
                .containsEntry("recovery", "stop-on-error");

        when(listener.isRunning()).thenReturn(false);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(indicator.health().getDetails()).containsEntry("state", "expected-stop");
    }

    @Test
    void unexpectedStopTakesPriorityEvenIfParentStillRuns() {
        var stopped = mock(MessageListenerContainer.class);
        when(stopped.isInExpectedState()).thenReturn(true);
        var failed = mock(MessageListenerContainer.class);
        when(registry.getListenerContainers()).thenReturn(List.of(stopped, failed));
        var health = new KafkaConsumerHealthIndicator(registry, "wiki.DLT");
        assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
        when(failed.isRunning()).thenReturn(true);
        assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.health().getDetails()).containsEntry("state", "unexpected-stop")
                .containsEntry("recovery", "dlt");
    }
}
