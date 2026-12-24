package net.javaguides.springboot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(OutputCaptureExtension.class)
class WikimediaSchemaTest {
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final MessageListenerContainer listener = mock(MessageListenerContainer.class);
    private final List<Map<String, Object>> columns = new ArrayList<>(List.of(
            Map.of("COLUMN_NAME", "id", "DATA_TYPE", "bigint", "EXTRA", "auto_increment"),
            Map.of("COLUMN_NAME", "event_id", "DATA_TYPE", "varbinary", "CHARACTER_MAXIMUM_LENGTH", 255L, "EXTRA", ""),
            Map.of("COLUMN_NAME", "wiki_event_data", "DATA_TYPE", "longtext", "CHARACTER_SET_NAME", "utf8mb4", "EXTRA", "")));
    private final List<Map<String, Object>> keys = new ArrayList<>(List.of(
            Map.of("INDEX_NAME", "PRIMARY", "COLUMN_NAME", "id"),
            Map.of("INDEX_NAME", "uk_event", "COLUMN_NAME", "event_id")));

    private AnnotationConfigApplicationContext context() {
        when(jdbc.queryForList(contains("information_schema.columns"))).thenReturn(columns);
        when(jdbc.queryForList(contains("information_schema.statistics"))).thenReturn(keys);
        when(listener.isAutoStartup()).thenReturn(true);
        var context = new AnnotationConfigApplicationContext();
        context.registerBean(JdbcTemplate.class, () -> jdbc);
        context.registerBean(MessageListenerContainer.class, () -> listener);
        context.register(WikimediaSchema.class);
        return context;
    }

    @Test
    void startsOnlyAfterVerification(CapturedOutput output) {
        try (var context = context()) {
            context.refresh();
            var order = inOrder(jdbc, listener);
            order.verify(jdbc).queryForList(contains("information_schema.statistics"));
            order.verify(listener).start();
            assertThat(output.getAll()).containsOnlyOnce("DATABASE_SCHEMA_VERIFIED")
                    .containsPattern("INFO.*DATABASE_SCHEMA_VERIFIED table=wikimedia_recentchange");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"table", "id", "event", "payload", "length", "binary", "primary", "missing",
            "prefix", "composite", "other", "wrong", "functional"})
    void driftPreventsListenerStartup(String drift, CapturedOutput output) {
        switch (drift) {
            case "table" -> columns.clear();
            case "id" -> columns.set(0, Map.of("DATA_TYPE", "bigint", "COLUMN_NAME", "id"));
            case "event" -> columns.remove(1);
            case "payload" -> columns.remove(2);
            case "length" -> columns.set(1, Map.of("COLUMN_NAME", "event_id", "DATA_TYPE", "varbinary", "CHARACTER_MAXIMUM_LENGTH", 254));
            case "binary" -> columns.set(1, Map.of("COLUMN_NAME", "event_id", "DATA_TYPE", "binary", "CHARACTER_MAXIMUM_LENGTH", 255));
            case "primary" -> keys.remove(0);
            case "missing" -> keys.remove(1);
            case "prefix" -> keys.set(1, Map.of("INDEX_NAME", "uk_event", "COLUMN_NAME", "event_id", "SUB_PART", 10));
            case "composite" -> keys.add(Map.of("INDEX_NAME", "uk_event", "COLUMN_NAME", "id"));
            case "other" -> keys.add(Map.of("INDEX_NAME", "SECRET_INDEX", "COLUMN_NAME", "wiki_event_data"));
            case "wrong" -> keys.set(1, Map.of("INDEX_NAME", "wrong", "COLUMN_NAME", "id"));
            case "functional" -> keys.add(Map.of("INDEX_NAME", "expression"));
        }
        try (var context = context()) {
            assertThatThrownBy(context::refresh).hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasStackTraceContaining("wikimedia_recentchange");
            verify(listener, never()).start();
            assertThat(output.getAll()).doesNotContain("DATABASE_SCHEMA_VERIFIED", "SECRET_INDEX");
        }
    }
}
