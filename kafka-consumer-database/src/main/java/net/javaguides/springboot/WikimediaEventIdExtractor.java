package net.javaguides.springboot;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

final class WikimediaEventIdExtractor {
    private static final int MAX_BYTES = 255;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private WikimediaEventIdExtractor() {
    }

    static byte[] extract(String payload) {
        JsonNode id;
        try {
            id = JSON.readTree(payload).path("meta").path("id");
        } catch (JsonProcessingException ex) {
            // Jackson exceptions can include excerpts of the raw event.
            throw new IllegalArgumentException("Invalid Wikimedia JSON");
        }
        if (!id.isTextual() || id.textValue().isBlank()) {
            throw new IllegalArgumentException("Expected a nonblank meta.id string");
        }

        try {
            // A fresh encoder reports unpaired surrogates instead of replacing them.
            ByteBuffer encoded = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(id.textValue()));
            if (encoded.remaining() > MAX_BYTES) {
                throw new IllegalArgumentException("meta.id exceeds 255 UTF-8 bytes");
            }
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            return bytes;
        } catch (CharacterCodingException ex) {
            throw new IllegalArgumentException("Invalid Unicode in meta.id", ex);
        }
    }
}
