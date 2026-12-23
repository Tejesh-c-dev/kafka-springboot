-- MANUAL MySQL 8 migration. Review and execute ONE stage at a time, never on startup.
-- Never run the entire file. Restart requires manual stage selection, not automatic idempotency.
-- STOP if any check fails, a result is unexpected, or a statement reports warnings/errors.
-- Pause every writer. Record group offsets, oldest lag, current row count and backup
-- checksums. Verify restore and disk space. Abort if Kafka time/byte retention cannot
-- cover lag + peak arrivals during migration, recovery and catch-up with margin.
-- Keep the backup and offset checkpoint together. DDL implicitly commits.
-- On interruption inspect the actual schema, skip completed DDL, rebuild temporary
-- tables from ALL rows, and repeat only missing batches. Never drop historical rows.

-- Recovery: ROLLBACK any open batch. Recheck actual column and indexes after any DDL,
-- including a lost response. Keep writers paused. Never retry DDL with a mismatched definition.
-- Rebuild stage 3, restore approved winners, recheck existing assignments and resume NULLs only.

-- 1. READ ONLY preflight. Require InnoDB, strict mode, writable utf8mb4 LONGTEXT
-- wiki_event_data, BIGINT AUTO_INCREMENT PRIMARY KEY (id), full metadata visibility,
-- no competing unique keys other than PRIMARY and the intended event index,
-- and no triggers that modify the first payload on a no-op update.
SELECT DATABASE(), VERSION(), @@sql_mode;
SHOW CREATE TABLE wikimedia_recentchange;
SHOW INDEX FROM wikimedia_recentchange;
SHOW TRIGGERS WHERE `Table` = 'wikimedia_recentchange';
SELECT COUNT(*) AS original_rows, MIN(id), MAX(id) FROM wikimedia_recentchange;

-- STOP. Confirm all preflight conditions before proceeding.
-- 2. DDL. Run only if event_id is absent. Otherwise verify VARBINARY(255)
-- and nullability. STOP on incompatible definitions. After DDL repeat stage 1.
ALTER TABLE wikimedia_recentchange ADD COLUMN event_id VARBINARY(255) NULL;

-- 3. TEMPORARY TABLES ONLY. Stage candidates in one session. JSON_VALID shields malformed legacy data.
-- MySQL may collapse duplicate JSON members and its whitespace rules differ from
-- Java. Before applying, reconcile candidates with WikimediaEventIdExtractor on
-- the backup. Exclude ambiguous rows from staging; never invent a replacement key.
DROP TEMPORARY TABLE IF EXISTS p3_candidates, p3_winners, p3_conflicts;
CREATE TEMPORARY TABLE p3_candidates (
    row_id BIGINT PRIMARY KEY,
    candidate VARBINARY(255) NOT NULL,
    KEY ix_candidate (candidate)
);
INSERT INTO p3_candidates (row_id, candidate)
SELECT id, CAST(CONVERT(JSON_UNQUOTE(token) USING utf8mb4) AS BINARY)
FROM (
    SELECT id, JSON_EXTRACT(IF(JSON_VALID(wiki_event_data), wiki_event_data, '{}'),
                            '$.meta.id') AS token
    FROM wikimedia_recentchange
) AS parsed
WHERE JSON_TYPE(token) = 'STRING'
  AND OCTET_LENGTH(CONVERT(JSON_UNQUOTE(token) USING utf8mb4)) BETWEEN 1 AND 255
  AND REGEXP_LIKE(JSON_UNQUOTE(token), '[^[:space:]]');

-- Review missing/invalid rows. Leave these IDs NULL.
SELECT r.id FROM wikimedia_recentchange r
LEFT JOIN p3_candidates c ON c.row_id = r.id WHERE c.row_id IS NULL;

CREATE TEMPORARY TABLE p3_winners (
    candidate VARBINARY(255) PRIMARY KEY,
    winner BIGINT NOT NULL UNIQUE
);
INSERT INTO p3_winners SELECT candidate, MIN(row_id) FROM p3_candidates GROUP BY candidate;

-- Preserve all identical duplicates, assigning only the earliest row the key.
-- Quarantine the entire group if any original payload differs byte-for-byte.
CREATE TEMPORARY TABLE p3_conflicts (candidate VARBINARY(255) PRIMARY KEY);
INSERT INTO p3_conflicts
SELECT DISTINCT c.candidate FROM p3_candidates c
JOIN p3_winners w ON w.candidate = c.candidate
JOIN wikimedia_recentchange r ON r.id = c.row_id
JOIN wikimedia_recentchange first_row ON first_row.id = w.winner
WHERE CAST(r.wiki_event_data AS BINARY) <> CAST(first_row.wiki_event_data AS BINARY);
SELECT c.row_id, HEX(c.candidate) FROM p3_candidates c
JOIN p3_conflicts f ON f.candidate = c.candidate;
-- STOP on conflicts. Record approved winner IDs outside this session. For each
-- group set p3_winners.winner to an approved member and remove ONLY the matching
-- p3_conflicts staging entry. Reapply the same decisions on any rerun.

-- 3b. READ ONLY. STOP if any query below returns rows. Recheck after every manual edit.
-- Every approved winner must belong to that exact binary candidate group.
SELECT w.winner, HEX(w.candidate) FROM p3_winners w
LEFT JOIN p3_candidates c ON c.row_id = w.winner
WHERE c.row_id IS NULL OR c.candidate <> w.candidate;
SELECT DISTINCT HEX(c.candidate) FROM p3_candidates c
LEFT JOIN p3_winners w ON w.candidate = c.candidate WHERE w.winner IS NULL;
SELECT * FROM p3_conflicts;
SELECT r.id FROM wikimedia_recentchange r
LEFT JOIN p3_winners w ON w.winner = r.id AND w.candidate = r.event_id
WHERE r.event_id IS NOT NULL AND w.winner IS NULL;

-- 4. DATA CHANGE. Repeat this transaction for bounded primary-key ranges. Set @lo and @hi
-- explicitly each time. Unset bounds update nothing. Review before COMMIT.
START TRANSACTION;
UPDATE wikimedia_recentchange r
JOIN p3_winners w ON w.winner = r.id
JOIN p3_candidates c ON c.row_id = w.winner AND c.candidate = w.candidate
LEFT JOIN p3_conflicts f ON f.candidate = w.candidate
SET r.event_id = w.candidate
WHERE r.event_id IS NULL AND r.id BETWEEN @lo AND @hi AND f.candidate IS NULL;
SELECT ROW_COUNT() AS rows_changed;
-- COMMIT;  -- after review, or ROLLBACK; on any discrepancy. Finish before DDL.

-- 5. READ ONLY. Rerun 3b. STOP if any missing winners, conflicts or duplicate
-- non-null keys appear, or any count or payload differs from the expected result.
-- Reconcile total rows, untouched payloads and every unresolved NULL to the backup.
SELECT w.winner FROM p3_winners w LEFT JOIN wikimedia_recentchange r
ON r.id = w.winner AND r.event_id = w.candidate WHERE r.id IS NULL;
SELECT HEX(event_id), COUNT(*) FROM wikimedia_recentchange
WHERE event_id IS NOT NULL GROUP BY event_id HAVING COUNT(*) > 1;
SELECT COUNT(*) AS total_rows, COUNT(*) - COUNT(event_id) AS unresolved_rows
FROM wikimedia_recentchange;

-- 6. DDL. Only if no equivalent index exists. STOP on any unexpected unique key.
ALTER TABLE wikimedia_recentchange
    ADD CONSTRAINT uk_wikimedia_recentchange_event_id UNIQUE (event_id);
-- 7. READ ONLY. Require exactly PRIMARY (id) and one full UNIQUE (event_id)
-- among unique indexes. Each must have one row and Sub_part=NULL. Repeat stage 5.
SHOW INDEX FROM wikimedia_recentchange WHERE Non_unique = 0;

-- Start the new consumer only after verification. Resume the same group; monitor
-- KAFKA_LISTENER_STOPPED and decreasing lag. On failure pause all writers, repair
-- or restore the checkpoint, reconcile offsets and replay retained data as needed.
-- Never reset offsets forward or resume the old unrestricted writer automatically.
-- Separate later approval only, after zero unresolved rows and old writers retired:
-- ALTER TABLE wikimedia_recentchange MODIFY event_id VARBINARY(255) NOT NULL;
