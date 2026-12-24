package net.javaguides.springboot;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@EnabledIfEnvironmentVariable(named = "PHASE3_KAFKA_IT", matches = "true")
class KafkaBatchReplayIT {
    private static final String TOPIC = "phase3-replay";
    private static final String GROUP = "phase3-test";

    @Test
    void replaysAfterWriteBeforeCommitAndStopsAtMalformedRecord() throws Exception {
        var broker = new EmbeddedKafkaBroker(1, true, 1, TOPIC);
        broker.afterPropertiesSet();
        try {
            String first = "{\"meta\":{\"id\":\"first\"}}";
            String last = "{\"meta\":{\"id\":\"last\"}}";
            try (var producer = new KafkaProducer<>(KafkaTestUtils.producerProps(broker),
                    new StringSerializer(), new StringSerializer())) {
                for (String payload : new String[]{first, "{}", last}) {
                    producer.send(new ProducerRecord<>(TOPIC, payload)).get(10, TimeUnit.SECONDS);
                }
            }
            var repository = mock(WikimediaDataRepository.class);
            var listener = new KafkaDatabaseConsumer(repository);
            var interruptAfterWrite = new AtomicBoolean(true);
            MessageListener<String, byte[]> callback = record -> {
                listener.consume(record.value());
                if (interruptAfterWrite.getAndSet(false)) {
                    throw new IllegalStateException("Simulated failure after database commit");
                }
            };

            runUntilStopped(broker, callback);
            assertNoCommitPast(broker, 0);
            runUntilStopped(broker, callback);
            assertNoCommitPast(broker, 1);
            verify(repository, times(2)).insertIfAbsent(any(), eq(first));
            verify(repository, never()).insertIfAbsent(any(), eq(last));
        } finally {
            broker.destroy();
        }
    }

    private void runUntilStopped(EmbeddedKafkaBroker broker, MessageListener<String, byte[]> callback)
            throws InterruptedException {
        var props = new ContainerProperties(TOPIC);
        props.setAckMode(ContainerProperties.AckMode.BATCH);
        props.setMessageListener(callback);
        var factory = new DefaultKafkaConsumerFactory<>(KafkaTestUtils.consumerProps(GROUP, "false", broker),
                new StringDeserializer(), new ByteArrayDeserializer());
        var container = new KafkaMessageListenerContainer<>(factory, props);
        container.setCommonErrorHandler(new KafkaErrorHandlerConfig().kafkaErrorHandler(
                new ConsumerMetrics(new SimpleMeterRegistry())));
        var stopped = new CountDownLatch(1);
        container.setApplicationEventPublisher(event -> {
            if (event instanceof ConsumerStoppedEvent) {
                stopped.countDown();
            }
        });
        try {
            container.start();
            assertThat(stopped.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(container.isInExpectedState()).isFalse();
        } finally {
            container.stop();
        }
    }

    private void assertNoCommitPast(EmbeddedKafkaBroker broker, long failedOffset) throws Exception {
        var offset = KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), GROUP, TOPIC, 0);
        assertThat(offset == null || offset.offset() <= failedOffset).isTrue();
    }
}
