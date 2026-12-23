package net.javaguides.springboot;

import net.javaguides.springboot.repository.WikimediaDataRepository;
import org.aopalliance.intercept.MethodInterceptor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.aop.framework.Advised;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "PHASE3_DISPOSABLE_IT", matches = "true")
@ExtendWith(OutputCaptureExtension.class)
class Phase3IntegrationIT {
    private static final String TABLE = "wikimedia_recentchange";
    private static final String CREATE = "CREATE TABLE " + TABLE
            + " (id BIGINT AUTO_INCREMENT PRIMARY KEY, wiki_event_data LONGTEXT CHARACTER SET utf8mb4";
    private static final String USER = System.getenv("PHASE3_TEST_USER");
    private static final String PASSWORD = System.getenv("PHASE3_TEST_PASSWORD");

    private static String url(String db) {
        int port = Integer.parseInt(System.getenv("PHASE3_TEST_PORT"));
        assertThat(port).isBetween(1024, 65535).isNotEqualTo(3306);
        return "jdbc:mysql://127.0.0.1:" + port + "/p3_" + db;
    }

    private static DriverManagerDataSource source(String db) {
        return new DriverManagerDataSource(url(db), USER, PASSWORD);
    }

    @Test
    void schemaDrift() {
        JdbcTemplate jdbc = new JdbcTemplate(source("gate"));
        var gate = new WikimediaSchema(jdbc);
        assertThatThrownBy(gate::afterPropertiesSet).hasMessageContaining("InnoDB");
        jdbc.execute(CREATE + ") ENGINE=InnoDB");
        for (String change : List.of("", "ADD event_id BINARY(255)", "MODIFY event_id VARBINARY(254)",
                "MODIFY event_id VARBINARY(255)", "ADD UNIQUE prefix_key (event_id(10))",
                "DROP INDEX prefix_key, ADD UNIQUE combined (event_id,id)",
                "DROP INDEX combined, ADD UNIQUE uk (event_id), ADD UNIQUE other (wiki_event_data(10))")) {
            if (!change.isEmpty()) jdbc.execute("ALTER TABLE " + TABLE + " " + change);
            assertThatThrownBy(gate::afterPropertiesSet).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(TABLE);
        }
        jdbc.execute("ALTER TABLE " + TABLE + " DROP INDEX other");
        gate.afterPropertiesSet();
        System.out.println("EVIDENCE schema: 8 invalid states rejected, corrected schema accepted");
    }

    private static ConfigurableApplicationContext boot(String brokers, String topic, String group) {
        return new SpringApplicationBuilder(SpringBootConsumerApplication.class).run(
                "--spring.datasource.url=" + url("events"), "--spring.datasource.username=" + USER,
                "--spring.datasource.password=" + PASSWORD, "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.sql.init.mode=never", "--spring.kafka.bootstrap-servers=" + brokers,
                "--spring.kafka.consumer.group-id=" + group, "--spring.kafka.topic.name=" + topic,
                "--spring.jpa.properties.hibernate.show_sql=false", "--logging.level.org.apache.kafka=WARN");
    }

    private static void await(BooleanSupplier ready) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Timed out waiting for broker or listener");
            Thread.sleep(100);
        }
    }

    private static long committed(AdminClient admin, String group, String topic) {
        try {
            var offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS).get(new TopicPartition(topic, 0));
            return offset == null ? -1 : offset.offset();
        } catch (Exception ex) {
            throw new AssertionError(ex);
        }
    }

    private static byte[] json(String id) {
        return ("{\"meta\":{\"id\":\"" + id + "\"},\"text\":\"雪🚀\uFFFD\"}").getBytes(UTF_8);
    }

    @Test
    void bootListener(CapturedOutput output) throws Exception {
        var jdbc = new JdbcTemplate(source("events"));
        jdbc.execute(CREATE + ", event_id VARBINARY(255)) ENGINE=InnoDB");
        String name = "p3-" + UUID.randomUUID();
        var broker = new EmbeddedKafkaBroker(1, true, 1, name+"bad", name+"db", name+"replay");
        broker.brokerProperty("group.initial.rebalance.delay.ms", "0");
        try {
            broker.afterPropertiesSet();
            String brokers = broker.getBrokersAsString();
            try (var admin = AdminClient.create(Map.of("bootstrap.servers", brokers));
                 var producer = new KafkaProducer<>(KafkaTestUtils.producerProps(broker),
                         new StringSerializer(), new ByteArraySerializer())) {
                assertThatThrownBy(() -> {
                    try (var ignored = boot(brokers, name+"bad", name+"blocked")) {
                        fail("Boot accepted a missing unique key");
                    }
                }).hasRootCauseInstanceOf(IllegalStateException.class).hasStackTraceContaining("full UNIQUE");
                assertThat(admin.listConsumerGroups().all().get(10, TimeUnit.SECONDS)).isEmpty();
                System.out.println("EVIDENCE Boot refused missing unique key; no group joined");
                jdbc.execute("ALTER TABLE " + TABLE + " ADD UNIQUE uk(event_id)");
                jdbc.execute("CREATE TRIGGER reject_db BEFORE INSERT ON " + TABLE
                        + " FOR EACH ROW BEGIN IF NEW.event_id='db' THEN SIGNAL SQLSTATE '45000' "
                        + "SET MESSAGE_TEXT='isolated database failure'; END IF; END");
                for (String mode : List.of("bad", "db", "replay")) {
                    String topic = name + mode;
                    String group = topic + "-group";
                    var writes = new AtomicInteger();
                    try (var ctx = boot(brokers, topic, group)) {
                        var listener = ctx.getBean(KafkaListenerEndpointRegistry.class)
                                .getListenerContainers().iterator().next();
                        assertThat(listener.getContainerProperties().getAckMode()).isEqualTo(ContainerProperties.AckMode.BATCH);
                        var repo = (Advised) ctx.getBean(WikimediaDataRepository.class);
                        // Outside the real repository transaction, before the Kafka listener returns.
                        repo.addAdvice(0, (MethodInterceptor) call -> {
                            if (!call.getMethod().getName().equals("insertIfAbsent")) return call.proceed();
                            int count = writes.incrementAndGet();
                            Object result = call.proceed();
                            if (mode.equals("replay") && count == 2) throw new IllegalStateException("post-commit interrupt");
                            return result;
                        });
                        producer.send(new ProducerRecord<>(topic, json("seed-"+mode))).get(10, TimeUnit.SECONDS);
                        await(() -> committed(admin, group, topic) == 1);
                        byte[] data = json(mode);
                        if (mode.equals("bad")) {
                            data = "{\"meta\":{\"id\":\"bad\"},\"text\":\"PRIVATE_MARKER!\"}".getBytes(UTF_8);
                            data[data.length - 3] = (byte) 0xff;
                        }
                        assertThat(producer.send(new ProducerRecord<>(topic, data)).get(10, TimeUnit.SECONDS).offset()).isOne();
                        await(() -> !listener.isRunning() && !listener.isInExpectedState());
                        await(() -> output.getAll().contains("KAFKA_LISTENER_STOPPED listener=" + listener.getListenerId()
                                + " group=" + group));
                        String category = switch (mode) {
                            case "bad" -> "validation";
                            case "db" -> "database";
                            default -> "listener";
                        };
                        assertThat(output.getAll().contains("group=" + group + " topic=" + topic
                                + " partition=0 offset=1 category=" + category + " type=")).isTrue();
                        assertThat(output.getAll().contains("PRIVATE_MARKER")).isFalse();
                        assertThat(writes.get()).isEqualTo(mode.equals("bad") ? 1 : 2);
                    }
                    long before = committed(admin, group, topic);
                    assertThat(before).isOne();
                    String lookup = "SELECT id FROM " + TABLE + " WHERE event_id=?";
                    var ids = jdbc.queryForList(lookup, Long.class, mode.getBytes(UTF_8));
                    System.out.printf("EVIDENCE %s failed=1 committed=%d calls=%d ids=%s abnormal=true%n",
                            mode, before, writes.get(), ids);
                    if (!mode.equals("replay")) {
                        assertThat(ids).isEmpty();
                        continue;
                    }
                    assertThat(ids).hasSize(1);
                    try (var restarted = boot(brokers, topic, group)) {
                        await(() -> committed(admin, group, topic) == 2);
                        assertThat(jdbc.queryForList(lookup, Long.class, mode.getBytes(UTF_8))).isEqualTo(ids);
                        assertThat(jdbc.queryForObject("SELECT wiki_event_data FROM " + TABLE + " WHERE event_id=?",
                                String.class, mode.getBytes(UTF_8))).isEqualTo(new String(json(mode), UTF_8));
                        System.out.println("EVIDENCE restart committed=2 unchanged ids=" + ids);
                    }
                }
            }
        } finally {
            broker.destroy();
        }
    }

    @Test
    void stagedMigrationWithInterruptedBackfill() throws Exception {
        String[] sql = Files.readString(Path.of("db", "phase3-event-id.sql"))
                .replaceAll("(?m)--.*$", "").trim().split(";");
        assertThat(sql).hasSize(27);
        var ds = source("history");
        var jdbc = new JdbcTemplate(ds);
        // Only a brand-new, empty fixture is eligible for this rehearsal.
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()",
                Integer.class)).isZero();
        jdbc.execute(CREATE + ") ENGINE=InnoDB");
        String duplicate = new String(json("same"), UTF_8);
        var originals = List.of(duplicate, duplicate, new String(json("clash"), UTF_8),
                "{\"meta\":{\"id\":\"clash\"},\"approved\":true}", "{}", "{", "{\"meta\":{\"id\":42}}",
                new String(json(" "), UTF_8), new String(json("é".repeat(128)), UTF_8),
                new String(json("雪".repeat(85)), UTF_8), new String(json("Case"), UTF_8),
                new String(json("case"), UTF_8), "{\"meta\":{\"id\":\"a\",\"id\":\"b\"}}");
        for (String payload : originals) {
            jdbc.update("INSERT INTO " + TABLE + " (wiki_event_data) VALUES (?)", payload);
        }
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            try (ResultSet r = s.executeQuery(sql[0])) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString(1)).isEqualTo("p3_history");
                assertThat(r.getString(3)).contains("STRICT");
                System.out.println("EVIDENCE migration server=" + r.getString(2));
            }
            try (ResultSet r = s.executeQuery(sql[1])) {
                assertThat(r.next()).isTrue();
                assertThat(r.getString(2)).contains("ENGINE=InnoDB", "utf8mb4", "AUTO_INCREMENT");
            }
            assertThat(firstColumn(s, sql[2])).hasSize(1);
            assertThat(firstColumn(s, sql[3])).isEmpty();
            assertThat(firstColumn(s, sql[4])).containsExactly("13");
            s.execute(sql[5]);
        }
        for (int pass = 0; pass < 2; pass++) {
            try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
                assertThat(firstColumn(s, "SHOW COLUMNS FROM " + TABLE + " LIKE 'event_id'")).containsExactly("event_id");
                for (int i = 6; i <= 8; i++) s.execute(sql[i]);
                // MySQL collapses duplicate members. Reconcile before choosing winners.
                for (int i = 0; i < originals.size(); i++) {
                    byte[] expected;
                    try {
                        expected = WikimediaEventIdExtractor.extract(originals.get(i));
                    } catch (IllegalArgumentException invalid) {
                        s.executeUpdate("DELETE FROM p3_candidates WHERE row_id=" + (i + 1));
                        continue;
                    }
                    try (ResultSet r = s.executeQuery("SELECT candidate FROM p3_candidates WHERE row_id=" + (i + 1))) {
                        assertThat(r.next()).isTrue();
                        assertThat(r.getBytes(1)).isEqualTo(expected);
                    }
                }
                assertThat(firstColumn(s, sql[9])).containsExactlyInAnyOrder("5","6","7","8","9","13");
                for (int i = 10; i <= 13; i++) s.execute(sql[i]);
                assertThat(firstColumn(s, sql[14])).containsExactlyInAnyOrder("3","4");
                s.executeUpdate("UPDATE p3_winners SET winner=2 WHERE candidate='clash'");
                assertThat(firstColumn(s, sql[15])).containsExactly("2");
                s.executeUpdate("UPDATE p3_winners SET winner=4 WHERE candidate='clash'");
                assertThat(s.executeUpdate("DELETE FROM p3_conflicts WHERE candidate='clash'")).isOne();
                for (int i = 15; i <= 18; i++) assertThat(firstColumn(s, sql[i])).isEmpty();
                if (pass == 0) {
                    batch(s, sql, 1, 4, 2);
                    s.execute("COMMIT");
                    batch(s, sql, 5, 13, 3);
                    // Lose the session with the second batch uncommitted.
                    continue;
                }
                assertThat(firstColumn(s, "SELECT id FROM " + TABLE + " WHERE event_id IS NOT NULL ORDER BY id"))
                        .containsExactly("1","4");
                batch(s, sql, 5, 13, 3);
                s.execute("COMMIT");
                for (int i : new int[]{15,16,17,18,22,23}) assertThat(firstColumn(s, sql[i])).isEmpty();
                try (ResultSet r = s.executeQuery(sql[24])) {
                    assertThat(r.next()).isTrue();
                    assertThat(r.getInt(1)).isEqualTo(13);
                    assertThat(r.getInt(2)).isEqualTo(8);
                }
                verifyHistory(s, originals);
                s.execute(sql[25]);
                assertThat(firstColumn(s, sql[26])).hasSize(2);
                for (int i : new int[]{15,16,17,18,22,23}) assertThat(firstColumn(s, sql[i])).isEmpty();
                verifyHistory(s, originals);
            }
        }
        new WikimediaSchema(jdbc).afterPropertiesSet();
        System.out.println("EVIDENCE historical=13 preserved=13 unresolved=8 winners=[1,4,10,11,12] "
                + "wrong winner rejected; after interruption=[1,4]; recovered=3; final gate accepted");
    }

    private static void verifyHistory(Statement s, List<String> originals) throws Exception {
        try (ResultSet r = s.executeQuery("SELECT id,wiki_event_data,event_id FROM " + TABLE + " ORDER BY id")) {
            for (int i = 1; i <= originals.size(); i++) {
                assertThat(r.next()).isTrue();
                assertThat(r.getInt(1)).isEqualTo(i);
                String payload = originals.get(i - 1);
                assertThat(r.getBytes(2)).isEqualTo(payload.getBytes(UTF_8));
                if (Set.of(1,4,10,11,12).contains(i)) {
                    assertThat(r.getBytes(3)).isEqualTo(WikimediaEventIdExtractor.extract(payload));
                } else {
                    assertThat(r.getBytes(3)).isNull();
                }
            }
            assertThat(r.next()).isFalse();
        }
    }

    private static List<String> firstColumn(Statement s, String query) throws Exception {
        var values = new ArrayList<String>();
        try (ResultSet r = s.executeQuery(query)) {
            while (r.next()) values.add(r.getString(1));
        }
        return values;
    }

    private static void batch(Statement s, String[] sql, int lo, int hi, int expected) throws Exception {
        s.execute("SET @lo=" + lo + ", @hi=" + hi);
        s.execute(sql[19]);
        assertThat(s.executeUpdate(sql[20])).isEqualTo(expected);
        assertThat(firstColumn(s, sql[21])).containsExactly(String.valueOf(expected));
    }
}
