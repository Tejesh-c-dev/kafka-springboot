package net.javaguides.springboot;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

@Component
final class KafkaConsumerHealthIndicator implements HealthIndicator {
    private final KafkaListenerEndpointRegistry registry;
    private final String recovery;

    KafkaConsumerHealthIndicator(KafkaListenerEndpointRegistry registry,
                                 @Value("${consumer.recovery.dlt-topic:}") String dlt) {
        this.registry = registry;
        this.recovery = dlt.isBlank() ? "stop-on-error" : "dlt";
    }

    @Override
    public Health health() {
        var containers = registry.getListenerContainers();
        if (containers.isEmpty()) {
            return result(Health.unknown(), "not-initialized");
        }
        boolean stopped = false;
        for (var container : containers) {
            if (!container.isInExpectedState()) {
                return result(Health.down(), "unexpected-stop");
            }
            if (!container.isRunning()) {
                stopped = true;
            }
        }
        return stopped ? result(Health.outOfService(), "expected-stop")
                : result(Health.up(), "running");
    }

    private Health result(Health.Builder health, String state) {
        return health.withDetail("state", state).withDetail("recovery", recovery).build();
    }
}
