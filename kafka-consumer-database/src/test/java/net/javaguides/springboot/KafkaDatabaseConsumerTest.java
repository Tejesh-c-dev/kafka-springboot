package net.javaguides.springboot;

import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaDatabaseConsumerTest {
    private static final String PAYLOAD = "{\n  \"title\": \"Café\", \"meta\":{\"id\":\"雪\"}, \"id\":42\n}\n";

    @Mock
    private WikimediaDataRepository repository;

    @Test
    void sendsOneBinaryKeyAndTheExactOriginalPayload() {
        new KafkaDatabaseConsumer(repository).consume(PAYLOAD.getBytes(UTF_8));
        verify(repository).insertIfAbsent("雪".getBytes(UTF_8), PAYLOAD);
        verifyNoMoreInteractions(repository);
    }

    @Test
    void delegatesRepeatedDeliveriesToTheAtomicWrite() {
        KafkaDatabaseConsumer consumer = new KafkaDatabaseConsumer(repository);
        consumer.consume(PAYLOAD.getBytes(UTF_8));
        consumer.consume(PAYLOAD.getBytes(UTF_8));
        verify(repository, times(2)).insertIfAbsent("雪".getBytes(UTF_8), PAYLOAD);
    }

    @Test
    void rejectsMissingMetadataBeforeWriting() {
        KafkaDatabaseConsumer consumer = new KafkaDatabaseConsumer(repository);
        assertThatThrownBy(() -> consumer.consume("{\"id\":42}".getBytes(UTF_8)))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(repository);
    }

    @Test
    void propagatesTheOriginalRepositoryFailure() {
        KafkaDatabaseConsumer consumer = new KafkaDatabaseConsumer(repository);
        RuntimeException failure = new RuntimeException("Database unavailable");
        doThrow(failure).when(repository).insertIfAbsent(any(), anyString());
        assertThatThrownBy(() -> consumer.consume(PAYLOAD.getBytes(UTF_8))).isSameAs(failure);
    }

    @Test
    void neverTreatsAnUnrelatedConstraintFailureAsADuplicate() {
        KafkaDatabaseConsumer consumer = new KafkaDatabaseConsumer(repository);
        var failure = new DataIntegrityViolationException("Other constraint");
        doThrow(failure).when(repository).insertIfAbsent(any(), anyString());
        assertThatThrownBy(() -> consumer.consume(PAYLOAD.getBytes(UTF_8))).isSameAs(failure);
    }

    @Test
    void preservesAsciiAndValidReplacementCharacter() {
        var consumer = new KafkaDatabaseConsumer(repository);
        for (String id : new String[]{"ascii", "\uFFFD"}) {
            String json = "{\"meta\":{\"id\":\"" + id + "\"}}\r\n";
            consumer.consume(json.getBytes(UTF_8));
            verify(repository).insertIfAbsent(id.getBytes(UTF_8), json);
        }
    }

    @Test
    void rejectsMalformedBytesEvenOutsideIdAndIncompleteSequencesBeforeParsing() {
        var consumer = new KafkaDatabaseConsumer(repository);
        byte[] malformed = PAYLOAD.getBytes(UTF_8);
        malformed[PAYLOAD.indexOf("Café")] = (byte) 0xff;
        byte[] invalidId = PAYLOAD.getBytes(UTF_8);
        invalidId[PAYLOAD.substring(0, PAYLOAD.indexOf("雪")).getBytes(UTF_8).length] = (byte) 0xff;
        for (byte[] bytes : new byte[][]{malformed, invalidId, {(byte) 0xe2, (byte) 0x82}}) {
            assertThatThrownBy(() -> consumer.consume(bytes))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("UTF-8");
        }
        assertThatThrownBy(() -> consumer.consume(null)).isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(repository);
    }
}
