package net.javaguides.springboot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WikimediaEventIdExtractorTest {
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "{", "null", "[]", "{}", "{\"id\":1}", "{\"meta\":null}",
            "{\"meta\":{}}", "{\"meta\":{\"id\":null}}", "{\"meta\":{\"id\":42}}",
            "{\"meta\":{\"id\":true}}", "{\"meta\":{\"id\":[]}}", "{\"meta\":{\"id\":{}}}",
            "{\"meta\":{\"id\":\"\"}}", "{\"meta\":{\"id\":\" \\t\"}}",
            "{\"meta\":{\"id\":\"\\uD800\"}}", "{\"meta\":{\"id\":\"a\",\"id\":\"b\"}}",
            "{\"meta\":{\"id\":\"a\"}} {}"})
    void rejectsMissingInvalidOrAmbiguousIdentity(String payload) {
        assertThatThrownBy(() -> WikimediaEventIdExtractor.extract(payload))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void preservesCaseSpacesAndUnicodeWithoutNormalization() {
        String id = " Abé e\u0301 🚀 ";
        assertThat(WikimediaEventIdExtractor.extract(json(id))).isEqualTo(id.getBytes(UTF_8));
    }

    @Test
    void measuresTheLimitInUtf8Bytes() {
        String id = "é".repeat(127);
        assertThat(WikimediaEventIdExtractor.extract(json(id + "x"))).hasSize(255);
        assertThatThrownBy(() -> WikimediaEventIdExtractor.extract(json(id + "é")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private String json(String id) {
        return "{\"meta\":{\"id\":\"" + id + "\"}}";
    }
}
