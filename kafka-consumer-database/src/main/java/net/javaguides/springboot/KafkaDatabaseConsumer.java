package net.javaguides.springboot;

import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

@Service
public class KafkaDatabaseConsumer {

    private final WikimediaDataRepository dataRepository;

    public KafkaDatabaseConsumer(WikimediaDataRepository dataRepository) {
        this.dataRepository = dataRepository;
    }

    static final class InvalidEvent extends IllegalArgumentException {
        InvalidEvent(String reason) {
            super(reason);
        }
    }

    public void consume(byte[] value) {
        if (value == null) {
            throw new InvalidEvent("Missing Kafka value");
        }
        String eventMessage;
        byte[] eventId;
        try {
            eventMessage = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(value)).toString();
            eventId = WikimediaEventIdExtractor.extract(eventMessage);
        } catch (CharacterCodingException ex) {
            throw new InvalidEvent("Invalid Kafka UTF-8");
        } catch (IllegalArgumentException ex) {
            throw new InvalidEvent(ex.getMessage());
        }
        dataRepository.insertIfAbsent(eventId, eventMessage);
    }
}
