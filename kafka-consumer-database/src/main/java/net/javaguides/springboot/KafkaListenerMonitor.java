package net.javaguides.springboot;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.event.ConsumerStartedEvent;
import org.springframework.kafka.event.ContainerStoppedEvent;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.TransactionException;

import java.util.List;

public class KafkaListenerMonitor extends CommonContainerStoppingErrorHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaListenerMonitor.class);
    private final ConsumerMetrics metrics;

    KafkaListenerMonitor(ConsumerMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void handleRemaining(Exception ex, List<ConsumerRecord<?, ?>> records,
                                Consumer<?, ?> consumer, MessageListenerContainer container) {
        failure(container, ex, records.isEmpty() ? null : records.get(0));
        super.handleRemaining(ex, records, consumer, container);
    }

    @Override
    public void handleOtherException(Exception ex, Consumer<?, ?> consumer,
                                     MessageListenerContainer container, boolean batchListener) {
        failure(container, ex, null);
        super.handleOtherException(ex, consumer, container, batchListener);
    }

    // ContainerStoppedEvent has no record or cause. Capture them before stopping.
    private void failure(MessageListenerContainer container, Exception ex, ConsumerRecord<?, ?> record) {
        Throwable cause = ex;
        while (cause instanceof ListenerExecutionFailedException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        // The publication site already logged this failure with the send cause.
        if (cause instanceof KafkaRecoveryListener.DltPublicationFailure) {
            return;
        }
        String category = record == null ? "consumer" : "listener";
        if (cause instanceof DataAccessException || cause instanceof TransactionException) {
            category = "database";
        } else if (cause instanceof IllegalArgumentException && record != null) {
            category = "validation";
        }
        String coordinates = record == null ? "" : " topic=" + record.topic()
                + " partition=" + record.partition() + " offset=" + record.offset();
        LOGGER.error("KAFKA_LISTENER_FAILURE listener={} group={}{} category={} type={}",
                container.getListenerId(), container.getGroupId(), coordinates, category, cause.getClass().getName());
    }

    @EventListener
    public void onStarted(ConsumerStartedEvent event) {
        MessageListenerContainer container = event.getSource(MessageListenerContainer.class);
        if (container.isRunning()) {
            LOGGER.info("KAFKA_LISTENER_STARTED listener={} group={}",
                    container.getListenerId(), container.getGroupId());
        }
    }

    @EventListener
    public void onStopped(ContainerStoppedEvent event) {
        MessageListenerContainer container = event.getSource(MessageListenerContainer.class);
        if (!container.isInExpectedState()) {
            metrics.listenerStops.increment();
            LOGGER.error("KAFKA_LISTENER_STOPPED listener={} group={} Check failure and retention before restarting",
                    container.getListenerId(), container.getGroupId());
        }
    }
}
