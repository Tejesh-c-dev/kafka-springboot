package net.javaguides.springboot;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.launchdarkly.eventsource.MessageEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.concurrent.SettableListenableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.only;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@Timeout(5)
class WikimediaChangesHandlerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private final SettableListenableFuture<SendResult<String, String>> future = new SettableListenableFuture<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger(WikimediaChangesHandler.class);
    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private Level previousLevel;

    @BeforeEach
    void setUp() {
        when(kafkaTemplate.send(anyString(), anyString())).thenReturn(future);
        previousLevel = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(logs);
        logs.stop();
        logger.setLevel(previousLevel);
    }

    @Test
    void sendsExactlyOnceForOneEvent() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "changes");

        handler.onMessage("message", new MessageEvent("{\"id\":42}"));

        verify(kafkaTemplate, only()).send(anyString(), anyString());
    }

    @Test
    void preservesTheOriginalPayloadIncludingWhitespace() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "changes");
        String payload = "{\n  \"title\": \"Caf\u00e9\", \"id\": 42\n}\n";

        handler.onMessage("message", new MessageEvent(payload));

        ArgumentCaptor<String> value = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(anyString(), value.capture());
        assertThat(value.getValue()).isEqualTo(payload);
    }

    @Test
    void sendsToTheTopicProvidedToTheHandler() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "custom-topic");

        handler.onMessage("message", new MessageEvent("{\"id\":42}"));

        verify(kafkaTemplate).send("custom-topic", "{\"id\":42}");
    }

    @Test
    void logsMetadataOnlyAfterPublicationSucceeds() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "changes");
        handler.onMessage("message", new MessageEvent("original payload"));
        assertThat(logs.list).isEmpty();

        RecordMetadata metadata = new RecordMetadata(new TopicPartition("changes", 2), 37L, 0, 0L, -1, 16);
        future.set(new SendResult<>(new ProducerRecord<>("changes", "original payload"), metadata));

        assertThat(logs.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
            assertThat(event.getFormattedMessage()).contains("topic=changes", "partition=2", "offset=37")
                    .doesNotContain("original payload");
        });
    }

    @Test
    void logsAsynchronousFailureWithoutRetrying() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "changes");
        handler.onMessage("message", new MessageEvent("original payload"));
        assertThat(logs.list).isEmpty();

        future.setException(new TimeoutException("Delivery expired"));

        assertFailureLogged("Delivery expired");
        verify(kafkaTemplate, only()).send("changes", "original payload");
    }

    @Test
    void logsImmediateFailureAndContinuesProcessing() throws Exception {
        WikimediaChangesHandler handler = new WikimediaChangesHandler(kafkaTemplate, "changes");
        when(kafkaTemplate.send("changes", "original payload")).thenThrow(new TimeoutException("No metadata"));

        handler.onMessage("message", new MessageEvent("original payload"));
        assertFailureLogged("No metadata");

        handler.onMessage("message", new MessageEvent("next payload"));
        verify(kafkaTemplate).send("changes", "original payload");
        verify(kafkaTemplate).send("changes", "next payload");
    }

    private void assertFailureLogged(String message) {
        assertThat(logs.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
            assertThat(event.getFormattedMessage()).contains("topic=changes").doesNotContain("original payload");
            assertThat(event.getThrowableProxy().getMessage()).isEqualTo(message);
        });
    }
}
