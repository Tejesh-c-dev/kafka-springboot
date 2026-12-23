# Phase 3 production runbook

Use the matching release manifest and db/phase3-event-id.sql. This is a manual MySQL 8 migration. Execute one reviewed stage at a time. Never submit the whole file. Record operator, reviewer, UTC time and evidence for every GO. Any missing evidence, warning, mismatch or failed check means STOP. Keep writers fenced while investigating.

## 1. Freeze and prove recoverability

- Verify the release hashes, target cluster, topic, group, database, effective credentials and schema. Disable automatic restarts, stop every consumer and database writer, drain transactions and confirm the group is inactive. Record upstream traffic and ensure any upstream pause is lossless.
- Capture a consistent full backup with schema, triggers, data, row count, ID range, per-row payload bytes or hashes and checksum. Restore into an isolated environment and compare schema, counts, IDs and payload hashes. Record restore duration, free disk and backup location. Retain the verified backup, checkpoints, approvals and hashes together through catch-up and the rollback window.
- Capture one row for **every partition** while frozen. Verify the partition list and commits remain unchanged across the backup.

| UTC | Backup ID | Cluster | Group | Topic | Partition | Committed next C | Earliest retained L | Log end E | Oldest lag age | Lag bytes |
|---|---|---|---|---|---|---|---|---|---|---|

C is the next offset to consume. If record 0 succeeded and 1 failed, C=1 means retry 1. After successful replay C=2. Never add one to C. A database write may precede the Kafka commit. Batch replay and gaps mean C-1 cannot establish the last durable row.

- For each partition require L <= C <= E and continuous availability of required history. Confirm time and byte retention cover existing lag plus peak arrivals through migration, outage, restore, replay and catch-up with margin. Check cleanup policy, group-offset expiry and sustained catch-up throughput above ingress. Monitor headroom throughout. STOP before margin is exhausted. Missing commits, changed partitions, lost history or unknown bounds require investigation. Never rely on auto-offset-reset=earliest to recover expired records.
- GO only after restore proof, retention sign-off and SQL stage 1 checks pass. Verify strict mode, metadata access, table and key definitions, and absence of unsafe triggers. Apply stage 2 only if absent and repeat preflight.

## 2. Reconcile before assignment

- Run the release WikimediaEventIdExtractor.extract against **every** frozen backup row, including SQL omissions. Preserve row ID, payload hash, exact UTF-8 ID bytes in hex or rejection reason. Java is authoritative. MySQL may collapse duplicate keys, classify whitespace differently or disagree on JSON validity and Unicode. Never trim, normalize or synthesize IDs.
- Compare stage 3 candidates both ways by row ID and bytes. STOP on any difference. Resolve and document each discrepancy against Java, include confirmed Java-only candidates, exclude invalid or ambiguous rows and account for each remaining NULL. Rebuild winners and conflict groups from the reconciled set after any candidate change.
- MIN(row_id) is provisional. No automatic assignment is authorized. Confirm identical payloads byte for byte before approving the lowest ID. Quarantine differing payload groups until a reviewer approves an exact member. Preserve every historical row. Save the signed candidate comparison, exclusions and winner map outside the session with backup and release hashes.
- GO only when an independent reviewer confirms every winner matches Java and its group, all conflicts are resolved and stage 3b returns no rows. SQL checks alone cannot grant approval.

## 3. Migrate and verify

- Stage 4 requires explicit bounded ranges and expected counts. Compare actual changes and assignments to the signed map before each commit. Roll back discrepancies. Record committed ranges. Stage 5 must reconcile every row, original payload, winner and unresolved NULL with the backup and decision record.
- DDL implicitly commits. Finish transactions before stage 6. Add only a missing index. Stage 7 requires exactly the primary ID and full unique event_id among unique keys. Repeat stages 3b and 5 and verify schema. Leave historical NULLs nullable.
- On interruption roll back any open batch. Inspect actual schema and data after uncertain responses. Skip completed DDL and stop on incompatible definitions. Rebuild staging from all rows, repeat Java reconciliation, restore signed decisions, verify existing assignments and resume only missing NULL assignments. Repeat all verification gates.

## 4. Restart or restore

- Immediately before **every** restart or recovery, re-read partition membership, commits, L and E. Recheck retention and L <= required next offset <= E per partition. For a normal cutover require unchanged frozen commits. STOP on missing or unexpected positions. Record the comparison.
- On failure fence writers and stop the group again. Preserve the failed state and current offsets. For full restoration verify the backup checksum, restore the matching database and recheck schema, counts and payloads. Repeat migration gates if the backup predates migration. Use the backup's paired C for each partition, never a newer live commit. Confirm all intervening writes are replayable.
- With the group inactive, review a per-partition rewind plan, obtain recovery approval, restore positions to the paired C and read them back. Never advance a position to skip records. If history is unavailable, stop and recover missing data from verified archives before reconsidering restart. Never automatically reactivate the old writer.
- GO with the verified new consumer and same group only after all gates pass. Monitor schema startup, KAFKA_LISTENER_FAILURE, KAFKA_LISTENER_STOPPED, per-partition commits, lag, retention and database integrity. On abnormal stop, stalled catch-up or discrepancy, fence and investigate. Repair the cause without skipping the failed record. Close recovery only after catch-up and data reconciliation.
