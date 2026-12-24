package net.javaguides.springboot;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConsumerMetricsTest {
    @Test
    void registersOnlyFixedUntaggedMetersAndTimesBothOutcomes() {
        var clock = new MockClock();
        var registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
        try {
            var metrics = new ConsumerMetrics(registry);
            metrics.processingSuccess.increment();
            metrics.processingFailure.increment();
            metrics.retryAttempts.increment(2);
            metrics.retryExhausted.increment();
            metrics.dltPublished.increment();
            metrics.dltFailures.increment();
            metrics.listenerStops.increment();
            metrics.processingDuration.record(() -> clock.add(Duration.ofMillis(5)));
            var failure = new IllegalArgumentException("SECRET");
            assertThatThrownBy(() -> metrics.processingDuration.record((Runnable) () -> {
                clock.add(Duration.ofMillis(7));
                throw failure;
            })).isSameAs(failure);

            assertThat(registry.getMeters()).hasSize(8)
                    .allSatisfy(meter -> assertThat(meter.getId().getTags()).isEmpty());
            for (String suffix : new String[]{"processing.success", "processing.failure", "retry.exhausted",
                    "dlt.published", "dlt.failures", "listener.stops"}) {
                assertThat(registry.get("wikimedia.consumer." + suffix).counter().count()).isEqualTo(1);
            }
            assertThat(registry.get("wikimedia.consumer.retry.attempts").counter().count()).isEqualTo(2);
            var timer = registry.get("wikimedia.consumer.processing.duration").timer();
            assertThat(timer.count()).isEqualTo(2);
            assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(12);
        } finally {
            registry.close();
        }
    }
}
