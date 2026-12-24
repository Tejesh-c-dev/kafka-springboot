package net.javaguides.springboot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.context.annotation.Lazy;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@Lazy(false)
final class WikimediaSchema implements InitializingBean {
    private static final Logger LOG = LoggerFactory.getLogger(WikimediaSchema.class);
    private final JdbcTemplate jdbc;

    WikimediaSchema(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // Eager singleton initialization precedes SmartLifecycle.start() of the Kafka registry.
    @Override
    public void afterPropertiesSet() {
        var columns = jdbc.queryForList("""
                SELECT c.COLUMN_NAME, c.DATA_TYPE, c.EXTRA, c.CHARACTER_MAXIMUM_LENGTH, c.CHARACTER_SET_NAME
                FROM information_schema.columns c
                JOIN information_schema.tables t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
                WHERE BINARY c.TABLE_SCHEMA = BINARY DATABASE() AND BINARY c.TABLE_NAME = 'wikimedia_recentchange'
                  AND t.TABLE_TYPE = 'BASE TABLE' AND t.ENGINE = 'InnoDB'
                """);
        require(!columns.isEmpty(), "InnoDB table missing or metadata inaccessible");
        require(columns.stream().anyMatch(c -> column(c, "id", "bigint") && "auto_increment".equals(c.get("EXTRA"))),
                "expected BIGINT AUTO_INCREMENT id");
        require(columns.stream().anyMatch(c -> column(c, "event_id", "varbinary")
                        && "255".equals(String.valueOf(c.get("CHARACTER_MAXIMUM_LENGTH")))),
                "expected writable VARBINARY(255) event_id");
        require(columns.stream().anyMatch(c -> column(c, "wiki_event_data", "longtext")
                        && "utf8mb4".equals(c.get("CHARACTER_SET_NAME"))),
                "expected writable utf8mb4 LONGTEXT wiki_event_data");

        // MySQL can take the no-op branch on ANY unique conflict. Count every key part.
        var keys = jdbc.queryForList("""
                SELECT INDEX_NAME, COLUMN_NAME, SUB_PART FROM information_schema.statistics
                WHERE BINARY TABLE_SCHEMA = BINARY DATABASE() AND BINARY TABLE_NAME = 'wikimedia_recentchange'
                  AND NON_UNIQUE = 0
                """);
        require(keys.size() == 2 && keys.stream().allMatch(k -> k.get("SUB_PART") == null)
                        && keys.stream().anyMatch(k -> "PRIMARY".equals(k.get("INDEX_NAME")) && "id".equals(k.get("COLUMN_NAME")))
                        && keys.stream().anyMatch(k -> !"PRIMARY".equals(k.get("INDEX_NAME")) && "event_id".equals(k.get("COLUMN_NAME"))),
                "require only PRIMARY KEY (id) and full UNIQUE (event_id), key parts found: " + keys.size());
        LOG.info("DATABASE_SCHEMA_VERIFIED table=wikimedia_recentchange");
    }

    private static boolean column(Map<String, Object> row, String name, String type) {
        return name.equals(row.get("COLUMN_NAME")) && type.equals(row.get("DATA_TYPE"))
                && !String.valueOf(row.get("EXTRA")).contains("GENERATED");
    }

    private static void require(boolean valid, String reason) {
        if (!valid) {
            throw new IllegalStateException("wikimedia_recentchange: " + reason + ". Review db/phase3-event-id.sql before restarting.");
        }
    }
}
