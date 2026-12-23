package net.javaguides.springboot;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlerConfig {
    @Bean
    KafkaListenerMonitor kafkaErrorHandler() {
        return new KafkaListenerMonitor();
    }
}
