package net.javaguides.springboot;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class KafkaErrorHandlerConfigTest {
    @Test
    void registersOneHandlerAndStopsWithoutRecoveringTheFailure() {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new);
            context.register(ConsumerMetrics.class, KafkaErrorHandlerConfig.class);
            context.refresh();
            CommonErrorHandler handler = context.getBean(CommonErrorHandler.class);
            assertThat(handler).isInstanceOf(CommonContainerStoppingErrorHandler.class);
            var container = mock(MessageListenerContainer.class);
            var failure = new IllegalArgumentException("Invalid event");
            assertThatThrownBy(() -> handler.handleRemaining(failure, List.of(), null, container))
                    .hasCause(failure);
            verify(container, timeout(2000)).stopAbnormally(any());
        }
    }
}
