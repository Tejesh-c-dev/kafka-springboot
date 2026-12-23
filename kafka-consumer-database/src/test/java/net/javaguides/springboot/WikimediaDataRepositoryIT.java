package net.javaguides.springboot;

import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

// Requires a disposable, already migrated test schema. Each repository call commits independently.
@EnabledIfEnvironmentVariable(named = "PHASE3_MYSQL_IT", matches = "true")
@DataJpaTest(properties = {
        "spring.datasource.url=jdbc:mysql://127.0.0.1:${PHASE3_TEST_PORT}/wikimedia_phase3_test",
        "spring.datasource.username=${PHASE3_TEST_USER}",
        "spring.datasource.password=${PHASE3_TEST_PASSWORD}",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.sql.init.mode=never"
})
@Import(WikimediaSchema.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class WikimediaDataRepositoryIT {
    @Autowired WikimediaDataRepository repository;
    @Autowired JdbcTemplate jdbc;

    @Test
    void preservesFirstPayloadAndDistinguishesBinaryKeys() {
        String suffix = UUID.randomUUID().toString();
        byte[] key = ("雪A" + suffix).getBytes(UTF_8);
        byte[] other = ("雪a" + suffix).getBytes(UTF_8);
        String original = "{\n \"title\":\"Café 🚀\"\n}\n";
        repository.insertIfAbsent(key, original);
        assertThat(payloads(key)).containsExactly(original);
        String lookup = "SELECT id FROM wikimedia_recentchange WHERE event_id = ?";
        Long originalId = jdbc.queryForObject(lookup, Long.class, key);
        repository.insertIfAbsent(key, original);
        repository.insertIfAbsent(key, "{}");
        repository.insertIfAbsent(other, "{}");
        assertThat(payloads(key)).containsExactly(original);
        assertThat(jdbc.queryForObject(lookup, Long.class, key)).isEqualTo(originalId);
        assertThat(payloads(other)).containsExactly("{}");
    }

    @Test
    void concurrentWritersCommitOnlyOneRow() throws Exception {
        byte[] key = UUID.randomUUID().toString().getBytes(UTF_8);
        var pool = Executors.newFixedThreadPool(2);
        var start = new CyclicBarrier(2);
        Callable<Void> insert = () -> {
            start.await(10, TimeUnit.SECONDS);
            repository.insertIfAbsent(key, "{}");
            return null;
        };
        try {
            var a = pool.submit(insert);
            var b = pool.submit(insert);
            a.get(30, TimeUnit.SECONDS);
            b.get(30, TimeUnit.SECONDS);
            assertThat(payloads(key)).containsExactly("{}");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void roundTripsFullBinaryKeyAndExactPayload() {
        String id = "🚀".repeat(54) + UUID.randomUUID() + "雪";
        String payload = "{\"meta\":{\"id\":\"" + id + "\"},\"title\":\"Café �\"}\r\n";
        byte[] key = WikimediaEventIdExtractor.extract(payload);
        assertThat(key).hasSize(255);
        repository.insertIfAbsent(key, payload);
        assertThat(jdbc.queryForObject("SELECT event_id FROM wikimedia_recentchange WHERE event_id = ?",
                byte[].class, key)).isEqualTo(key);
        assertThat(payloads(key)).containsExactly(payload);
    }

    private List<String> payloads(byte[] key) {
        return jdbc.queryForList("SELECT wiki_event_data FROM wikimedia_recentchange WHERE event_id = ?",
                String.class, key);
    }
}
