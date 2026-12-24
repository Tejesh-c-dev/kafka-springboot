package net.javaguides.springboot;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

@Component
final class ConsumerMetrics {
    private static final String PREFIX = "wikimedia.consumer.";

    final Counter processingSuccess;
    final Counter processingFailure;
    final Timer processingDuration;
    final Counter retryAttempts;
    final Counter retryExhausted;
    final Counter dltPublished;
    final Counter dltFailures;
    final Counter listenerStops;

    ConsumerMetrics(MeterRegistry registry) {
        processingSuccess = registry.counter(PREFIX + "processing.success");
        processingFailure = registry.counter(PREFIX + "processing.failure");
        processingDuration = registry.timer(PREFIX + "processing.duration");
        retryAttempts = registry.counter(PREFIX + "retry.attempts");
        retryExhausted = registry.counter(PREFIX + "retry.exhausted");
        dltPublished = registry.counter(PREFIX + "dlt.published");
        dltFailures = registry.counter(PREFIX + "dlt.failures");
        listenerStops = registry.counter(PREFIX + "listener.stops");
    }
}
