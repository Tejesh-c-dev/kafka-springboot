package net.javaguides.springboot;

import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.MessageEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.concurrent.ListenableFuture;

public class WikimediaChangesHandler implements EventHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaChangesHandler.class);

    private KafkaTemplate<String, String> kafkaTemplate;
    private String topic;

    public WikimediaChangesHandler(KafkaTemplate<String, String> kafkaTemplate, String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    @Override
    public void onOpen() throws Exception {

    }

    @Override
    public void onClosed() throws Exception {

    }

    @Override
    public void onMessage(String s, MessageEvent messageEvent) throws Exception {
        String payload = messageEvent.getData();
        ListenableFuture<SendResult<String, String>> future;
        try {
            future = kafkaTemplate.send(topic, payload);
        } catch (RuntimeException exception) {
            logPublishFailure(exception);
            return;
        }

        future.addCallback(result -> {
            var metadata = result.getRecordMetadata();
            LOGGER.debug("Published Wikimedia event to topic={}, partition={}, offset={}",
                    metadata.topic(), metadata.partition(), metadata.offset());
        }, this::logPublishFailure);
    }

    private void logPublishFailure(Throwable failure) {
        LOGGER.error("Failed to publish Wikimedia event to topic={}", topic, failure);
    }

    @Override
    public void onComment(String s) throws Exception {

    }

    @Override
    public void onError(Throwable throwable) {

    }
}
