package net.javaguides.springboot;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.concurrent.ListenableFuture;

import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLTransientConnectionException;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith({MockitoExtension.class, OutputCaptureExtension.class})
class KafkaRecoveryListenerTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ConsumerMetrics metrics = new ConsumerMetrics(registry);
    @Mock WikimediaDataRepository repository;
    @Mock KafkaTemplate<Object, Object> template;
    @Mock ListenableFuture<SendResult<Object, Object>> send;
    @Captor ArgumentCaptor<ProducerRecord<Object, Object>> published;

    private final ConsumerRecord<String, byte[]> valid = record("{\"meta\":{\"id\":\"SECRET\"}}".getBytes(UTF_8));

    private ConsumerRecord<String, byte[]> record(byte[] value) {
        return new ConsumerRecord<>("wiki", 2, 17, "PRIVATE", value);
    }

    private KafkaRecoveryListener listener(int retries) {
        return new KafkaRecoveryListener(new KafkaDatabaseConsumer(repository), template, metrics,
                "wiki", "wiki.DLT", retries, 0);
    }

    @Test
    void countsEachCompletedWriteIncludingReplay(CapturedOutput output) {
        doAnswer(call -> {
            assertThat(metrics.processingSuccess.count()).isZero();
            return null;
        }).doNothing().when(repository).insertIfAbsent(any(), anyString());
        var listener = listener(2);
        listener.listen(valid);
        listener.listen(valid);
        verify(repository, times(2)).insertIfAbsent(any(), anyString());
        assertThat(metrics.processingSuccess.count()).isEqualTo(2);
        assertThat(output.getAll()).doesNotContain("KAFKA_", "SECRET", "PRIVATE");
        assertThat(metrics.processingFailure.count()).isZero();
        assertThat(metrics.processingDuration.count()).isEqualTo(2);
        assertThat(metrics.retryAttempts.count()).isZero();
    }

    @Test
    void transientFailureThenSuccess() {
        doThrow(new QueryTimeoutException("SECRET")).doNothing().when(repository).insertIfAbsent(any(), anyString());
        listener(2).listen(valid);
        assertThat(metrics.processingSuccess.count()).isEqualTo(1);
        assertThat(metrics.processingFailure.count()).isZero();
        assertThat(metrics.processingDuration.count()).isEqualTo(2);
        assertThat(metrics.retryAttempts.count()).isEqualTo(1);
        assertThat(metrics.retryExhausted.count()).isZero();
        verify(repository, times(2)).insertIfAbsent(eq("SECRET".getBytes(UTF_8)), eq(new String(valid.value(), UTF_8)));
        verifyNoInteractions(template);
    }

    static List<RuntimeException> unsafeToRetry() {
        return List.of(
                new DataAccessResourceFailureException("unavailable"),
                new DataAccessResourceFailureException("access denied", new SQLInvalidAuthorizationSpecException()),
                new CannotCreateTransactionException("unclassified"),
                new CannotCreateTransactionException("unknown database error", new SQLException()),
                new CannotCreateTransactionException("pool timeout",
                        new SQLTransientConnectionException(new SQLInvalidAuthorizationSpecException())),
                new DataIntegrityViolationException("constraint", new SQLTransientConnectionException()));
    }

    @ParameterizedTest
    @MethodSource("unsafeToRetry")
    void persistentOrAmbiguousFailureEscapesToStoppingHandler(RuntimeException failure) {
        doThrow(failure).when(repository).insertIfAbsent(any(), anyString());
        assertThatThrownBy(() -> listener(2).listen(valid)).isSameAs(failure);
        assertThat(metrics.processingFailure.count()).isEqualTo(1);
        assertThat(metrics.processingSuccess.count()).isZero();
        assertThat(metrics.processingDuration.count()).isEqualTo(1);
        assertThat(metrics.retryAttempts.count()).isZero();
        verify(repository).insertIfAbsent(any(), anyString());
        verifyNoInteractions(template);
    }

    @Test
    void retriesTransactionWithExplicitlyTransientResourceCause() {
        var resource = new DataAccessResourceFailureException("connection", new SQLTransientConnectionException());
        doThrow(new CannotCreateTransactionException("transaction", resource)).doNothing()
                .when(repository).insertIfAbsent(any(), anyString());
        listener(2).listen(valid);
        verify(repository, times(2)).insertIfAbsent(any(), anyString());
        verifyNoInteractions(template);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void retriesWrappedConnectionFailureThenWaitsForDlt(int retries, CapturedOutput output) throws Exception {
        doThrow(new RuntimeException(new SQLTransientConnectionException())).when(repository)
                .insertIfAbsent(any(), anyString());
        when(template.send(published.capture())).thenReturn(send);
        when(send.get(10, TimeUnit.SECONDS)).thenAnswer(call -> {
            assertThat(output.getAll()).containsOnlyOnce("KAFKA_RETRIES_EXHAUSTED")
                    .doesNotContain("KAFKA_DLT_PUBLISHED");
            assertThat(metrics.dltPublished.count()).isZero();
            assertThat(metrics.retryExhausted.count()).isEqualTo(1);
            return null;
        });
        listener(retries).listen(valid);
        assertThat(metrics.retryAttempts.count()).isEqualTo(retries);
        assertThat(metrics.retryExhausted.count()).isEqualTo(1);
        assertThat(metrics.processingDuration.count()).isEqualTo(1 + retries);
        assertThat(metrics.processingFailure.count()).isEqualTo(1);
        assertThat(metrics.processingSuccess.count()).isZero();
        assertThat(metrics.dltPublished.count()).isEqualTo(1);
        assertThat(metrics.dltFailures.count()).isZero();
        verify(repository, times(1 + retries)).insertIfAbsent(any(), anyString());
        verify(send).get(10, TimeUnit.SECONDS);
        assertThat(published.getAllValues()).hasSize(1);
        assertThat(published.getValue().value()).isSameAs(valid.value());
        assertHeader("failure-category", "retries-exhausted");
        assertThat(output.getAll()).containsOnlyOnce("KAFKA_DLT_PUBLISHED")
                .containsPattern("WARN.*KAFKA_DLT_PUBLISHED.*category=retries-exhausted")
                .doesNotContain("SECRET", "PRIVATE", "KAFKA_DLT_PUBLICATION_FAILED");
        assertThat(output.getAll().lines().filter(line -> line.contains("KAFKA_RETRY_ATTEMPT")).count())
                .isEqualTo(retries);
    }

    @Test
    void exhaustionIsVisibleEvenWhenPublicationTimesOut(CapturedOutput output) throws Exception {
        doThrow(new RuntimeException("SECRET", new SQLTransientConnectionException("PASSWORD")))
                .when(repository).insertIfAbsent(any(), anyString());
        when(template.send(published.capture())).thenReturn(send);
        when(send.get(10, TimeUnit.SECONDS)).thenThrow(new TimeoutException("TOKEN"));
        assertThatThrownBy(() -> listener(1).listen(valid)).isInstanceOf(KafkaRecoveryListener.DltPublicationFailure.class);
        assertThat(output.getAll()).containsOnlyOnce("KAFKA_RETRY_ATTEMPT")
                .containsPattern("WARN.*KAFKA_RETRY_ATTEMPT topic=wiki.*retry=1 maxRetries=1")
                .containsOnlyOnce("KAFKA_RETRIES_EXHAUSTED")
                .containsPattern("WARN.*KAFKA_RETRIES_EXHAUSTED.*maxRetries=1.*cause=java.sql.SQLTransientConnectionException")
                .containsOnlyOnce("KAFKA_DLT_PUBLICATION_FAILED")
                .containsPattern("ERROR.*KAFKA_DLT_PUBLICATION_FAILED.*category=retries-exhausted.*cause=java.util.concurrent.TimeoutException")
                .containsSubsequence("KAFKA_RETRY_ATTEMPT", "KAFKA_RETRIES_EXHAUSTED", "KAFKA_DLT_PUBLICATION_FAILED")
                .doesNotContain("SECRET", "PASSWORD", "TOKEN", "PRIVATE", "KAFKA_DLT_PUBLISHED", "\tat ");
    }

    @Test
    void validationBypassesDatabaseAndPreservesOriginalBytes(CapturedOutput output) throws Exception {
        when(template.send(published.capture())).thenReturn(send);
        var listener = listener(2);
        for (byte[] value : new byte[][]{null, {(byte) 0xff}, "{SECRET".getBytes(UTF_8),
                "{\"meta\":{\"id\":42}}".getBytes(UTF_8)}) {
            var source = record(value);
            source.headers().add("token", "SECRET".getBytes(UTF_8));
            listener.listen(source);
            var dead = published.getValue();
            assertThat(dead.topic()).isEqualTo("wiki.DLT");
            assertThat(dead.key()).isEqualTo("PRIVATE");
            assertThat(dead.value()).isSameAs(value);
            assertThat(dead.headers().toArray()).hasSize(4);
            assertHeader("source-topic", "wiki");
            assertHeader("source-partition", "2");
            assertHeader("source-offset", "17");
            assertHeader("failure-category", "validation");
        }
        verify(send, times(4)).get(10, TimeUnit.SECONDS);
        assertThat(metrics.processingFailure.count()).isEqualTo(4);
        assertThat(metrics.processingDuration.count()).isEqualTo(4);
        assertThat(metrics.dltPublished.count()).isEqualTo(4);
        assertThat(metrics.retryExhausted.count()).isZero();
        assertThat(registry.getMeters()).allSatisfy(meter -> assertThat(meter.getId().getTags()).isEmpty());
        verifyNoInteractions(repository);
        assertThat(output.getAll()).doesNotContain("SECRET", "PRIVATE");
        listener.listen(valid);
        verify(repository).insertIfAbsent(any(), anyString());
    }

    private void assertHeader(String name, String expected) {
        assertThat(published.getValue().headers().lastHeader(name).value()).isEqualTo(expected.getBytes(UTF_8));
    }

    @Test
    void failedAcknowledgmentReachesStoppingHandler(CapturedOutput output) throws Exception {
        when(template.send(published.capture())).thenReturn(send);
        when(send.get(10, TimeUnit.SECONDS)).thenThrow(new ExecutionException(new RuntimeException("SECRET")));
        var source = record("SECRET".getBytes(UTF_8));
        var failure = catchThrowableOfType(() -> listener(2).listen(source), IllegalStateException.class);
        assertThat(failure).hasMessageContaining("DLT publication failed").hasNoCause();
        var container = mock(MessageListenerContainer.class);
        var handler = new KafkaErrorHandlerConfig().kafkaErrorHandler(metrics);
        assertThatThrownBy(() -> handler.handleRemaining(failure, List.of(source, valid), null, container))
                .hasCause(failure);
        verify(container, timeout(2000)).stopAbnormally(any());
        assertThat(metrics.processingFailure.count()).isEqualTo(1);
        assertThat(metrics.dltFailures.count()).isEqualTo(1);
        assertThat(metrics.dltPublished.count()).isZero();
        assertThat(metrics.listenerStops.count()).isZero();
        assertThat(output.getAll()).contains("DltPublicationFailure", "offset=17")
                .containsOnlyOnce("KAFKA_DLT_PUBLICATION_FAILED")
                .containsPattern("ERROR.*KAFKA_DLT_PUBLICATION_FAILED.*category=validation.*cause=java.lang.RuntimeException")
                .doesNotContain("SECRET", "PRIVATE", "KAFKA_DLT_PUBLISHED", "KAFKA_LISTENER_FAILURE");
    }

    @Test
    void interruptedBackoffAbortsWithoutAnotherWriteOrDlt(CapturedOutput output) {
        doThrow(new QueryTimeoutException("SECRET")).when(repository).insertIfAbsent(any(), anyString());
        var listener = new KafkaRecoveryListener(new KafkaDatabaseConsumer(repository), template, metrics,
                "wiki", "wiki.DLT", 2, 500);
        Thread.currentThread().interrupt();
        try {
            assertThatIllegalStateException().isThrownBy(() -> listener.listen(valid))
                    .withMessage("Consumer retry interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThat(output.getAll()).doesNotContain("KAFKA_RETRY_ATTEMPT", "KAFKA_RETRIES_EXHAUSTED");
        assertThat(metrics.processingFailure.count()).isEqualTo(1);
        assertThat(metrics.retryAttempts.count()).isZero();
        assertThat(metrics.retryExhausted.count()).isZero();
        verify(repository).insertIfAbsent(any(), anyString());
        verifyNoInteractions(template);
    }

    @Test
    void timeoutOrImmediateSendFailureCannotReturnSuccess() throws Exception {
        when(template.send(published.capture())).thenReturn(send).thenThrow(new RuntimeException("SECRET"));
        when(send.get(10, TimeUnit.SECONDS)).thenThrow(new TimeoutException("SECRET"));
        var listener = listener(1);
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> listener.listen(record(null))).hasMessageContaining("DLT publication failed")
                    .hasNoCause().hasMessageNotContaining("SECRET");
            assertThat(metrics.dltFailures.count()).isEqualTo(i + 1);
            assertThat(metrics.processingFailure.count()).isEqualTo(i + 1);
            assertThat(metrics.dltPublished.count()).isZero();
        }
    }

    @Test
    void unknownDatabaseErrorsAreNotPoisonMessages() {
        for (var failure : List.of(new IllegalArgumentException(), new DataIntegrityViolationException("constraint"))) {
            doThrow(failure).when(repository).insertIfAbsent(any(), anyString());
            assertThatThrownBy(() -> listener(2).listen(valid)).isSameAs(failure);
        }
        verify(repository, times(2)).insertIfAbsent(any(), anyString());
        verifyNoInteractions(template);
    }

    @Test
    void missingDestinationStopsAndLoopingDestinationIsRejected() {
        var consumer = new KafkaDatabaseConsumer(repository);
        var listener = new KafkaRecoveryListener(consumer, template, metrics, "wiki", "", 2, 0);
        assertThatThrownBy(() -> listener.listen(record(null))).isInstanceOf(KafkaDatabaseConsumer.InvalidEvent.class);
        assertThat(metrics.processingFailure.count()).isEqualTo(1);
        assertThat(metrics.dltFailures.count()).isZero();
        assertThatIllegalArgumentException().isThrownBy(() ->
                new KafkaRecoveryListener(consumer, template, metrics, "wiki", "wiki", 2, 0));
        verifyNoInteractions(template);
    }
}
