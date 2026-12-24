package net.javaguides.springboot;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.NonTransientDataAccessException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.sql.SQLNonTransientException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static java.nio.charset.StandardCharsets.UTF_8;

@Component
final class KafkaRecoveryListener {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaRecoveryListener.class);
    private final KafkaDatabaseConsumer consumer;
    private final KafkaTemplate<Object, Object> template;
    private final String dlt;
    private final int maxRetries;
    private final long backoffMs;
    private final ConsumerMetrics metrics;

    // Keep the potentially sensitive send exception out of the container's cause chain.
    static final class DltPublicationFailure extends IllegalStateException {
        DltPublicationFailure(Exception failure) {
            super("DLT publication failed: " + failure.getClass().getSimpleName());
        }
    }

    KafkaRecoveryListener(KafkaDatabaseConsumer consumer, KafkaTemplate<Object, Object> template,
                          ConsumerMetrics metrics,
                          @Value("${spring.kafka.topic.name}") String source,
                          @Value("${consumer.recovery.dlt-topic:}") String dlt,
                          @Value("${consumer.recovery.max-retries:2}") int maxRetries,
                          @Value("${consumer.recovery.backoff-ms:500}") long backoffMs) {
        if (source.equals(dlt) || maxRetries < 0 || backoffMs < 0) {
            throw new IllegalArgumentException("Invalid consumer recovery configuration");
        }
        this.consumer = consumer;
        this.template = template;
        this.metrics = metrics;
        this.dlt = dlt;
        this.maxRetries = maxRetries;
        this.backoffMs = backoffMs;
    }

    // Keep the batch pending until the write or DLT send succeeds. Each write starts
    // a fresh repository transaction. Any exception escaping here stops the container.
    @KafkaListener(topics = "${spring.kafka.topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(ConsumerRecord<String, byte[]> record) {
        for (int retries = 0; ; retries++) {
            if (retries > 0) {
                metrics.retryAttempts.increment();
                LOG.warn("KAFKA_RETRY_ATTEMPT topic={} partition={} offset={} category=transient retry={} maxRetries={}",
                        record.topic(), record.partition(), record.offset(), retries, maxRetries);
            }
            try {
                // Time each attempt, excluding backoff and DLT acknowledgement.
                metrics.processingDuration.record(() -> consumer.consume(record.value()));
                break;
            } catch (RuntimeException failure) {
                if (dlt.isBlank()) {
                    metrics.processingFailure.increment();
                    throw failure;
                }
                if (failure instanceof KafkaDatabaseConsumer.InvalidEvent) {
                    metrics.processingFailure.increment();
                    publish(record, "validation");
                    return;
                }
                if (!isTransient(failure)) {
                    metrics.processingFailure.increment();
                    throw failure;
                }
                if (retries == maxRetries) {
                    metrics.processingFailure.increment();
                    metrics.retryExhausted.increment();
                    LOG.warn("KAFKA_RETRIES_EXHAUSTED topic={} partition={} offset={} maxRetries={} type={} cause={}",
                            record.topic(), record.partition(), record.offset(), maxRetries, failure.getClass().getName(),
                            NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName());
                    publish(record, "retries-exhausted");
                    return;
                }
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    metrics.processingFailure.increment();
                    throw new IllegalStateException("Consumer retry interrupted");
                }
            }
        }
        metrics.processingSuccess.increment();
    }

    private static boolean isTransient(Throwable failure) {
        boolean retryable = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            // Resource and transaction wrappers alone give no retry signal.
            if (cause instanceof DataAccessResourceFailureException) {
                continue;
            }
            // A pool timeout can wrap a persistent authentication failure.
            if (cause instanceof NonTransientDataAccessException || cause instanceof SQLNonTransientException) {
                return false;
            }
            if (cause instanceof TransientDataAccessException || cause instanceof RecoverableDataAccessException
                    || cause instanceof SQLTransientException || cause instanceof SQLRecoverableException
                    || cause instanceof RetriableException) {
                retryable = true;
            }
        }
        return retryable;
    }

    private void publish(ConsumerRecord<String, byte[]> source, String reason) {
        var dead = new ProducerRecord<Object, Object>(dlt, source.key(), source.value());
        dead.headers().add("source-topic", source.topic().getBytes(UTF_8))
                .add("source-partition", Integer.toString(source.partition()).getBytes(UTF_8))
                .add("source-offset", Long.toString(source.offset()).getBytes(UTF_8))
                .add("failure-category", reason.getBytes(UTF_8));
        try {
            template.send(dead).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            metrics.dltFailures.increment();
            throw publicationFailure(source, reason, interrupted);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            metrics.dltFailures.increment();
            throw publicationFailure(source, reason, failure);
        }
        metrics.dltPublished.increment();
        LOG.warn("KAFKA_DLT_PUBLISHED topic={} partition={} offset={} category={}",
                source.topic(), source.partition(), source.offset(), reason);
    }

    private DltPublicationFailure publicationFailure(ConsumerRecord<?, ?> source, String reason, Exception failure) {
        LOG.error("KAFKA_DLT_PUBLICATION_FAILED topic={} partition={} offset={} category={} type={} cause={}",
                source.topic(), source.partition(), source.offset(), reason, DltPublicationFailure.class.getName(),
                NestedExceptionUtils.getMostSpecificCause(failure).getClass().getName());
        return new DltPublicationFailure(failure);
    }
}
