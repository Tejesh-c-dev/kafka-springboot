# Phase 5 operational runbook

**Complete and frozen** for the database consumer on Java 17, Spring Boot 2.6.7 and Spring Kafka 2.8.5. This guide covers observation and diagnosis. Release approval and recovery authorization are separate decisions.

## A. Check health over local JMX

1. On the consumer host, use an authorized account with local JVM attach access. Open JConsole, choose **Local Process** and confirm the consumer PID and instance. Do not enable remote JMX.
2. In **MBeans → org.springframework.boot → Endpoint**, select **Health → Operations → health**. Inspect the individual `kafkaConsumer` and `db` components even when the aggregate looks healthy. Requesting database health can access the configured datasource. Treat detailed results as sensitive.
3. Under **Metrics → Operations**, list metric names and query a full name from section B without tag filters. Record the instance, JVM start time and UTC sample time. Compare successive readings from the same process.

Health and Metrics are the only exposed Actuator endpoints. Other JVM MBeans may exist. There is no HTTP management endpoint or application-configured remote JMX connector. If the JVM never started or exited, use startup logs.

| kafkaConsumer status | state | Interpretation |
|---|---|---|
| UP | `running` | All registered containers report running and in their expected state. |
| DOWN | `unexpected-stop` | At least one container is outside its expected state. This takes precedence, including when a parent still reports running. |
| OUT_OF_SERVICE | `expected-stop` | At least one registered container is stopped normally and none reports an unexpected state. Confirm operator intent or disabled startup. |
| UNKNOWN | `not-initialized` | The registry contains no listener containers. Check startup and registration if this persists. |

The `recovery` detail is independent of lifecycle. A blank DLT destination selects `stop-on-error`, so failures escape without retries or publication. A configured destination selects `dlt`. Invalid events go directly to the DLT, classified transient failures use the retry budget, and other failures still stop consumption. A running listener can use either mode.

Boot's `db` contributor reports UP when its datasource check succeeds and DOWN on failure. It cannot prove write permissions, schema compatibility or successful commits. Listener UP and the startup event establish lifecycle only. Neither proves broker connectivity, partition assignment, completed polls or progress.

## B. Read the metrics

All eight application meters have fixed names and no application-defined tags. They live in the consumer JVM and reset on restart. Compare deltas within one JVM lifetime. Replayed deliveries can count again. Use broker offsets and database reconciliation for durable evidence.

| Meter | Type | When it changes and how to read it |
|---|---|---|
| `wikimedia.consumer.processing.success` | Counter | Once after processing returns from the database operation, including a no-op duplicate. Counts completed deliveries, not distinct rows or Kafka commits. |
| `wikimedia.consumer.processing.failure` | Counter | Once on final processing failure, including invalid input, exhausted retries, interrupted backoff and failures escaping to the stopping handler. A DLT outcome adds no second failure. A later successful retry within the same delivery adds none. |
| `wikimedia.consumer.processing.duration` | Timer | Records each call to consume, including failed attempts, decoding, validation and any repository work. Excludes retry sleep, DLT send and acknowledgement, and Kafka offset commit. Compare changes in total time and count to estimate mean attempt time when count increases. |
| `wikimedia.consumer.retry.attempts` | Counter | Once when each retry actually starts. Excludes the initial attempt and interrupted waits. Growth alongside successes can indicate transient pressure. |
| `wikimedia.consumer.retry.exhausted` | Counter | Once when a transient failure reaches the configured limit in DLT mode, before publication. A zero limit exhausts on the initial failure. |
| `wikimedia.consumer.dlt.published` | Counter | Once after the send future returns successfully. Includes validation and exhaustion. Acknowledgement alone cannot establish a source offset commit. |
| `wikimedia.consumer.dlt.failures` | Counter | Once per immediate send failure, failed acknowledgement, timeout or interrupted wait. A timeout leaves delivery uncertain. |
| `wikimedia.consumer.listener.stops` | Counter | Once per abnormal container-stop event observed. Normal stops and the initial error-handler invocation do not increment it. |

For example, a failed attempt followed by a successful retry adds two timer samples, one retry and one success. Exhaustion followed by a DLT timeout adds one final processing failure, one exhaustion and one DLT failure. Flat counters may reflect idle input. Check traffic before inferring a stall.

## C. Find diagnostic events

Source coordinates below mean topic, partition and offset. Correlate by instance, time and coordinates where available.

| Marker | Level | Trigger and diagnostic fields |
|---|---|---|
| `DATABASE_SCHEMA_VERIFIED` | INFO | All startup table, column and key checks passed. Includes the fixed table name. |
| `KAFKA_LISTENER_STARTED` | INFO | A consumer-started event arrives while its source container is running. Includes listener and group. |
| `KAFKA_RETRY_ATTEMPT` | WARN | An actual retry begins. Includes source coordinates, transient category, retry number and configured limit. |
| `KAFKA_RETRIES_EXHAUSTED` | WARN | The transient retry budget is spent, before any DLT result. Includes coordinates, limit, exception type and underlying cause class. |
| `KAFKA_DLT_PUBLISHED` | WARN | The DLT send was acknowledged. Includes source coordinates and category `validation` or `retries-exhausted`. |
| `KAFKA_DLT_PUBLICATION_FAILED` | ERROR | Send or acknowledgement failed, timed out or was interrupted. Includes coordinates, category, failure type and cause class. The handler suppresses the duplicate generic error. |
| `KAFKA_LISTENER_FAILURE` | ERROR | Other failures reaching the stopping handler. Includes listener, group, category, exception class and coordinates only when a record is available. |
| `KAFKA_LISTENER_STOPPED` | ERROR | A stopped container reports an unexpected state. Includes listener and group. Look back for the triggering error. |

These markers omit payloads, event IDs, Kafka keys, headers, tokens, credentials, raw exception messages and stack traces. There is no routine per-record INFO success event. Schema mismatch diagnostics omit raw index rows. Hibernate SQL output, formatting and SQL comments are disabled. Framework logs and detailed JMX results can still contain sensitive information. Share only sanitized evidence. The DLT carries original key and value data and requires restricted access.

## D. Troubleshoot before recovery

Capture UTC time, instance, recovery mode, component states, relevant meter deltas and sanitized log markers. Preserve offsets and retention evidence before any intervention. A restart resets local counters.

| Symptom | Diagnose | Recovery boundary |
|---|---|---|
| Unexpected listener stop | Match the stopped event to the preceding listener or publication error. Check group, category, source coordinates, database health and retention headroom. | Fence and investigate under the Phase 3 procedure. Repair the cause and obtain the applicable restart clearance. Never skip a record. |
| Database unavailable | Check `db`, startup errors, database failure classes and retry activity. Have the database operator check availability, network access, credentials, grants and pool capacity. | Restore authorized access. Check health and progress again. A stopped listener still needs the restart checks. |
| Retry exhaustion | Match the exhausted event to attempts and the subsequent DLT result. Check the cause class and database condition. | Resolve the underlying fault. Route acknowledged records for authorized DLT review. Follow the next row for failed sends. |
| DLT publication failure | Check the cause, destination, topic availability, write permissions and broker acknowledgement conditions. Treat a timeout as ambiguous. | Restore the publication path and reconcile possible delivery before authorized replay or restart. Avoid blind resends and offset advances. |
| Schema verification failure | Inspect the first startup failure and expected invariant. Distinguish metadata access failure from drift. A failed startup may leave JMX unavailable. | Keep writers fenced. Use the reviewed Phase 3 schema and migration procedure. Do not bypass verification or enable automatic DDL. |
| Healthy listener, progress unknown | Compare repeated timer and outcome readings against upstream traffic. Check assignment, committed offsets, log ends, lag and retention per partition using authorized Kafka tooling. | Confirm idle input or unassigned instances first. Escalate unexplained stalls under Phase 3. Do not reset offsets based on health alone. |

Use [Phase 3 production runbook](PHASE3-RUNBOOK.md), especially section 4, for restart, restore, retention and offset gates. The Phase 4 runbook is absent from this checkout. Consult the operator-approved Phase 4 recovery procedure before DLT handling or replay. If unavailable, escalate to the recovery owner and hold replay. [KafkaRecoveryListener](src/main/java/net/javaguides/springboot/KafkaRecoveryListener.java) documents current routing behavior only.

## E. Confirm configuration before deployment

Review effective overrides against [application.properties](src/main/resources/application.properties). Keep secrets out of tickets, command output and logs.

| Property | Repository setting | Operator decision |
|---|---|---|
| `spring.jmx.enabled` | `true` | Restrict local attach and confirm JVM flags do not expose remote access. |
| `management.endpoints.jmx.exposure.include` | `health,metrics` | Approve local readers for both endpoints. |
| `management.endpoints.web.exposure.exclude` | `*` | Keep HTTP exposure disabled. |
| `management.endpoint.health.show-details` | `always` | Restrict access to detailed health and database diagnostics. |
| `consumer.recovery.dlt-topic` | `${KAFKA_DLT_TOPIC:}` | Explicitly select stop-on-error or approve a dedicated destination distinct from the source, with write access, restricted readers, retention and replay ownership. |
| `consumer.recovery.max-retries` / `consumer.recovery.backoff-ms` | `2` / `500` | Approve nonnegative values against processing time, poll budget and retention. |
| `spring.kafka.producer.acks` / `spring.kafka.producer.properties[max.block.ms]` | `all` / `10000` | Consumer-side DLT sender only. Check broker durability and timing. The listener separately waits up to 10 seconds for the send result. |
| `spring.kafka.bootstrap-servers` / `spring.kafka.topic.name` / `spring.kafka.consumer.group-id` | Local broker, `wikimedia_recentchange`, `myGroup` | Confirm target cluster, source, group, permissions and existing positions. |
| `spring.kafka.consumer.enable-auto-commit` / `spring.kafka.consumer.auto-offset-reset` | `false` / `earliest` | Preserve commit behavior. Validate retained history independently of reset policy. |
| `spring.datasource.url` / `spring.datasource.username` / `spring.datasource.password` | Local database settings and `${DB_PASSWORD}` | Supply the approved target, least-privilege account and secret through protected configuration. |
| `spring.jpa.hibernate.ddl-auto` | `none` | Verify schema and metadata access before cutover. |
| `spring.jpa.properties.hibernate.show_sql`, `spring.jpa.properties.hibernate.format_sql`, `spring.jpa.properties.hibernate.use_sql_comments` | All `false` | Keep routine SQL diagnostics disabled. |
| `logging.level.org.springframework.kafka` / `logging.level.org.hibernate.engine.jdbc.spi.SqlExceptionHelper` | `INFO` / `OFF` | Keep record traces and SQL error data suppressed. Review log access and retention. |

Before release, confirm the reviewed artifact contains the complete working tree, including new sources. Record the applicable Phase 3 approvals and recovery evidence. Confirm the chosen recovery mode and the owners of local monitoring and incident response. Unit verification does not authorize deployment or establish live connectivity.
