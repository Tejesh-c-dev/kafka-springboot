package net.javaguides.springboot;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.support.ProducerListener;

@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlerConfig {
    @Bean
    KafkaListenerMonitor kafkaErrorHandler(ConsumerMetrics metrics) {
        var monitor = new KafkaListenerMonitor(metrics);
        // The monitor logs safe coordinates. Suppress the container's duplicate cause dump.
        monitor.setLogLevel(KafkaException.Level.DEBUG);
        return monitor;
    }

    @Bean
    ProducerListener<Object, Object> dltProducerListener() {
        // The listener checks the send result synchronously. Boot's default logs record contents.
        return new ProducerListener<>() {};
    }
}
