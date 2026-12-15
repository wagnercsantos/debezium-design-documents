# DDD-82: Exactly-once delivery for Debezium engine consumers and Debezium Server sinks

## Motivation

Debezium delivers change events at least once. After a crash, a connector resumes from the last stored offset, and the events it sent after that offset are sent again. With Kafka Connect, KIP-618 makes this exactly-once by writing the records and the source offsets in one Kafka transaction. The Debezium engine, the Quarkus extensions and Debezium Server have nothing similar: a consumer that writes to a system of its own has to recognize the events that are sent again by itself.

To do that today, a consumer needs two things the engine doesn't give it:

1. **Which events it has already seen.** The only per-event data is the source offset, a map whose meaning differs per connector. Some fields identify the event (PostgreSQL `lsn` and `lsn_events_processed`, Oracle LogMiner `commit_scn`, `txId` and `txSeq`). Others only say where the connector resumes, and can change when the same event is read again (Oracle LogMiner `scn`, PostgreSQL `xmin`). Only the connector knows which is which, and it differs even between the Oracle adapters. debezium/debezium-server#362 (exactly-once for the Zerobus sink) does this by parsing offsets, and the review there showed how fragile it is: dropping `scn` from the key, which LogMiner needs, made every change of an OpenLogReplicator transaction share one key.
2. **Which events the source will not send again.** That is decided by the offset commit, and the consumer doesn't see it: `RecordCommitter.markBatchFinished()` returns `void`. All tasks of an engine also share one offset writer, and a flush stores everything any task marked so far, so even a consumer that knew a commit happened couldn't tell which of its records it covered.

The same gap shows up elsewhere:
- debezium/dbz#1677 (exactly-once for the Debezium Server Kafka sink) needs to wrap the offset commit in a Kafka transaction.
- debezium/dbz#3265 proposes keeping sink state with the source offsets, which needs the engine to store it and carry it across commits.
- Embedded engine users who write to databases or APIs need the same thing and now build it by hand.

## Goals

1. Let a consumer recognize an event that is sent again after a restart, without knowing the offset format of any connector.
2. Let a consumer know exactly which events each offset commit covered, including with more than one task.
3. Give sinks one commit contract with two ways to take part:
   - a transactional sink writes its data and the offsets atomically;
   - an idempotent sink skips the events it already wrote.
4. Make it available to embedded engine users, the Quarkus extensions and Debezium Server, with the same API.
5. Change nothing for users who don't opt in: no new headers on Kafka topics, no change to the offset format, no change to when offsets are committed.

## Non-goals

- Exactly-once for snapshot records. Initial snapshots restart from scratch and incremental snapshots re-read whole chunks, so snapshot reads have no stable identity and stay at-least-once.
- Exactly-once across configuration changes that change which events a consumer sees: filters, SMTs, the table list, or an offset reset signal. Positions make these safe, because a replayed event is recognized or not, but events that were never seen are delivered as new.
- Kafka Connect deployments. They already have KIP-618.
- Relying on the order of positions. A sink compares positions for equality only. `source.sequence` also orders the events where the source allows it, but the design doesn't rely on it.

## Requirements

- An event position must be equal when the same event is read again after a restart from any earlier stored offset, and must differ for two events that the connector can send apart after a restart.
- When a connector cannot guarantee that, it must return no position, never a wrong one. A missing position downgrades that event to at-least-once. A wrong one could make a sink skip an event it never wrote.
- A sink must never skip an event because of a count or an ordering assumption. It may skip only an event whose position it recorded as written.
- A commit must store a participant's checkpoint and the source offsets it belongs to atomically, in every offset store.

## Proposed Changes

### Bounded contexts

The design splits the responsibilities into three contexts:

| Context | Owner | Owns |
|---|---|---|
| **Capture** | the source connector | the identity of an event (*event position*) and where it resumes (*resume point*) |
| **Coordination** | the engine and the offset store | the *commit boundary*: which offsets are stored, when, and together with what |
| **Delivery** | the sink or engine consumer | its own *checkpoint* and the decision to skip an event |

Today Delivery reaches into Capture's internals, the offset map, and Coordination tells Delivery nothing. With this design, Capture will publish the position of each event in `source.sequence`, and Coordination will publish what each commit stored. Delivery will depend only on these two published contracts, never on an offset format.

Ubiquitous language:

| Term | Meaning |
|---|---|
| Event position | The `sequence` field of the `source` block of a streaming event, with its `op`: it identifies the event within its source partition and stays the same when the event is read again. Published by the connector. |
| Resume point | The offset values a connector uses to decide where to start reading. Not part of the position. |
| Commit | One flush of the offset store. It has an id, increasing from 1 for each engine run, and the offset it stored for each source partition. |
| Commit participant | A component that the engine asks to prepare before a commit and tells about the result afterwards. |
| Checkpoint | A small map a participant asks the engine to store with the source offsets, in the same commit. |

### 1. Event position (Capture)

The position of a streaming change event is the `sequence` field of its `source` block, which the source schema of every connector already has as an optional string (`AbstractSourceInfo#sequence()`). An earlier version of this document proposed a header of its own; it moved to `sequence` after the discussion in debezium/dbz#3277 (see *Rejected Alternatives*).

#### Contract

The `AbstractSourceInfo#sequence()` Javadoc and the "Event positions" section of `configuration/eos.adoc` will state it:
- The sequence identifies a streaming data change event within its source partition: it is the same when the connector sends the event again after a restart from any earlier stored offset, and it differs for two events that the connector can send apart after a restart. The records of one change, such as the delete and the create of a primary key change, can share it, and their `op` tells them apart. A tombstone has no `source`; a sink can give it the position of the delete that it follows.
- Where the source allows it, the sequence also orders the events of a partition, compared element by element. Each connector documents whether it does.
- It is a JSON array of strings, but each element compares by the type of the value it holds: decimal numbers as numbers (`"9"` < `"10"`), fixed-width hexadecimal values as strings.
- Events that a snapshot reads, including an incremental snapshot, and schema change events have no sequence: `AbstractSourceInfoStructMaker` leaves it out when `snapshot` isn't `false`, and `SchemaChangeEvent` drops it from its source, which would otherwise hold the sequence of the last data change event. A synthetic value, such as the primary key for snapshot reads, can come later.
- Connectors fill it always. There is no option, since the field is already in every schema.

A consumer identifies an event by its source partition, `op` and `source.sequence`. A transformation that flattens the events, such as `ExtractNewRecordState`, removes `source` unless it adds the values back with `add.headers=op,source.sequence` (or `add.fields`). A sink should fail at start when such a transformation doesn't, and count the streaming records without a position.

#### Per connector

Each connector builds its sequence from the values it already uses to resume, and has a test that stops in the middle of a transaction, resumes, and compares `op` and `source.sequence` with those of a run without a restart.

| Connector | `sequence` | Orders the events |
|---|---|---|
| PostgreSQL | `[commit LSN of the event's transaction, lsn, lsn_events_processed]`. pgoutput sends the commit LSN with BEGIN; with decoderbufs, which doesn't, the first element stays the last commit LSN | yes |
| MySQL / MariaDB | with a GTID: `[gtid, event in the transaction, row]`; without: `[file, pos, row]` | only without a GTID, within one server |
| SQL Server | `[commit_lsn, command_id, change_lsn, event_serial_no]` | yes, per database |
| Oracle LogMiner | `[commit SCN of the event's transaction, txId, txSeq]` | no: on RAC, transactions of different redo threads can commit at the same SCN |
| Oracle OLR | `[scn, scn_idx, txId]` | no |
| Oracle XStream | `[lcr_position]` | no |
| MongoDB | `[_data of the resume token]` | not relied on |
| Db2, Informix, Vitess, Spanner, IBM i, Ingres | to be defined per connector, from the survey in debezium/dbz#3277. Spanner and CockroachDB already fill `sequence` with values of their own | |

- PostgreSQL: the first element was the last commit LSN, which after a restart before the first commit came from `lsn_proc`. The commit LSN of the event's own transaction doesn't depend on where the connector resumes. The third element tells apart the events at one LSN, such as the rows of a COPY.
- MySQL and MariaDB: with a GTID the sequence survives a failover but doesn't order the transactions; without one, the file and position change after a failover, which means duplicates, never loss. The InnoDB-based binary log of MariaDB 12.3 (`.ibb` files) reports the position of every event as 0, but always has GTIDs, so its events get the first form.
- Oracle: the buffered LogMiner adapter's `txSeq` counts the captured events of a transaction, so a change of the captured tables or of `log.mining.lob.enabled` between restarts can change the sequence of a replayed event, which means duplicates, never loss.

Cassandra doesn't dispatch through `EventDispatcher` and would need its own change.

### 2. Commit boundary (Coordination)

#### 2.1 What a commit stored

`DebeziumEngine.ConnectorCallback` will get a callback that tells what each commit stored:

```java
default void offsetsCommitted(CommittedOffsets committed) {
}

interface CommittedOffsets {
    /** The number of the commit, from 1 in the order of the commits of this engine run. */
    long id();

    /** For each source partition, the offset the commit stored. */
    Map<Map<String, ?>, Map<String, ?>> offsets();
}
```

- The tasks of an engine share one offset writer, and a flush takes everything marked so far. So the engine will wrap the writer of the offset store (`CommitTrackingOffsetStorageWriter`). The wrapper will keep the marked offsets and hand them to the store's writer only when a flush begins, so what it handed over is exactly what the flush stores.
- Offsets marked during a flush will go to the next one. A canceled flush will give its offsets back, and newer offsets will win.
- The engine will call the callback while it holds the lock that serializes commits, so the calls will follow the order of the commits across tasks. It won't call it when there was nothing to commit or the commit failed. A failure of the callback will be logged and won't fail the commit.
- A sink will know which of its records a commit covered by comparing, per partition, the stored offset with the offsets of the records it handled. This compares opaque maps for equality, without parsing them.

The first commits of debezium/debezium#8602 implement this part.

#### 2.2 Commit participants

The callback will be the last step of a general commit boundary:

```java
interface CommitParticipant {
    String name();

    /** Called before the offsets are flushed: flush pending writes; return the checkpoint to store, or empty to keep the last one. */
    Optional<Map<String, ?>> prepare(long commitId) throws Exception;

    /** The offsets and checkpoints are stored. */
    void committed(CommittedOffsets committed);

    /** The commit failed after prepare(). The offsets are not stored, unless the store timed out after writing them. */
    void aborted(long commitId, Throwable cause);

    /** The checkpoint stored with the offset of a source partition, when the connector first reads that offset. */
    void restored(Map<String, ?> sourcePartition, Map<String, ?> checkpoint);
}
```

Participants will be registered with `DebeziumEngine.Builder.using(CommitParticipant)`. The method will default to `UnsupportedOperationException`, like `shutdown()`.

A commit will run these steps under the commit lock:
1. Stop if nothing is pending.
2. `prepare()` each participant. If one fails, call `aborted()` on the ones already prepared and store nothing.
3. Merge each checkpoint into every offset entry of the flush, under the reserved prefix `__debezium.commit.<participant>.`.
4. Flush, wait for the store, and call `task.commit()`.
5. Call `committed()` on each participant and `offsetsCommitted()` on the connector callback. The checkpoints are stripped from `offsets()`.
6. If the flush fails, call `aborted()`.

How the checkpoints are stored:
- **Atomicity.** The checkpoint will be written in the same offset entry as the source offset, and writing one entry is atomic in every offset store: file, Kafka, JDBC, Redis, NATS, ConfigMap. A separate entry for the sink would not be atomic on Redis or NATS.
- **Carry-forward.** The engine commits on its own for records dropped by SMTs, for polls that return no records, for heartbeats and on stop. All of these will go through the same boundary, so the latest checkpoint will be merged into every entry the engine writes. Without this, the next commit would write a plain connector offset and lose the checkpoint.
- **Restore.** The engine will wrap the offset reader. It will strip the reserved keys before the connector's loader sees the offset, and pass them to `restored()`. Connector loaders already ignore unknown keys, but stripping keeps the connectors unaware of checkpoints.

#### 2.3 Transactional participants

A transactional sink can do better than a checkpoint: it can write the source offsets in the same transaction as its data, so that after a crash either both are there or neither is. This is the idea of letting the engine delegate storing the offsets to the sink. The design will do it by letting the offset store join the sink's transaction, not by making the sink the offset store.

The offsets reach the store already serialized by the store's writer: `DefaultOffsetStorageWriter` serializes them with Jackson, and `KafkaConnectOffsetStorageWriterAdapter` with Kafka Connect's `JsonConverter`. The store's reader finds an offset by the bytes of its key, so only the writer can serialize them the same way. The engine never holds the serialized offsets. So the store will join the transaction through its writer:

```java
/** An offset store whose writer can write the offsets in the transaction of a commit participant. */
interface TransactionalOffsetStore<T> extends OffsetStore {
    /** The type of transaction it can join, checked against the participant's at start. */
    Class<T> transactionType();

    @Override
    TransactionalOffsetStorageWriter<T> createWriter(String namespace);
}

interface TransactionalOffsetStorageWriter<T> extends OffsetStorageWriter {
    /** Serializes the offsets of this flush, like doFlush(), and writes them in the transaction without committing it. */
    void doFlush(T transaction) throws Exception;

    /** The transaction was committed: the flush is complete. */
    void flushCommitted();

    /** The transaction was aborted: the offsets of this flush go back to the next one, as with cancelFlush(). */
    void flushAborted();
}

interface TransactionalCommitParticipant<T> extends CommitParticipant {
    /** The type of its transaction. */
    Class<T> transactionType();

    /** The transaction that holds the data written since the last commit. */
    T transaction(long commitId);

    /** Commits the transaction: the data and the offsets together. */
    void commit(long commitId) throws Exception;
}
```

A commit with a transactional participant will run these steps:
1. `prepare()`: the sink writes its pending data in its open transaction.
2. The engine calls `beginFlush()` and then `doFlush(participant.transaction(commitId))` on the store's writer, which writes the serialized offsets in the transaction.
3. `commit()`: the data and the offsets are committed together. The engine calls `flushCommitted()`.
4. `committed()` is called. If a step fails after the transactional participant was prepared, the engine calls `flushAborted()` and `aborted()`, in which the sink aborts the transaction if it's still open.
5. When `commit()` itself fails, the engine can't tell whether the transaction was stored. So after any such failure, the engine will make no more commits, not even when it stops, and will fail. When it starts again, the connector resumes from the stored offsets, and the records whose data wasn't stored are sent again.

Rules:
- An engine will accept at most one transactional participant, since one transaction can't span two destinations. It will fail at start if it has a second one, if the configured offset store isn't a `TransactionalOffsetStore`, or if the store's `transactionType()` can't take the participant's transaction.
- The SPI will come with its first real store, the Kafka offset store, and will be tested with a real Kafka transaction: commit, abort and fencing (debezium/debezium#8602). An SPI tested only with a stand-in store would miss what the real stores need. The Kafka sink follows in debezium/dbz#1677.
- **Kafka** (debezium/dbz#1677): the Kafka sink and the Kafka offset store will share one transactional producer, which will be the transaction. The Kafka offset store is Kafka Connect's `KafkaOffsetBackingStore`, so Debezium will need a store of its own around it that writes the offsets with the producer of the transaction, to the partition that `KafkaOffsetBackingStore` would choose for the key. A `transactional.id` per engine will fence a zombie instance, and the store will read the offsets with `read_committed`, as in KIP-618.
- **JDBC:** with `JdbcOffsetBackingStore` configured on the target database, the transaction will be the sink's `java.sql.Connection`.
- Reads will stay with the offset store. On start, the engine will read the offsets as it does today, so the tooling and signals that work on the offset store keep working, and the sink needs no restore logic.

### 3. How sinks take part (Delivery)

| Kind of sink | Examples | Takes part with |
|---|---|---|
| Transactional, with the offsets in the same transaction | Kafka (debezium/dbz#1677), JDBC with a JDBC offset store in the target database | a transactional participant (2.3): the offset store writes the offsets in the sink's transaction, and the sink commits the data and the offsets together. This is KIP-618's model. |
| Idempotent, whose destination can be asked what it has | JDBC upsert with a position column, Iceberg with the position in the snapshot summary | the event position. It stores the position with the data, for example in a column or in the metadata of the destination's commit, and skips a replayed event whose position it finds. It doesn't need a participant checkpoint. |
| Idempotent, whose destination can't be asked | Zerobus, HTTP APIs with an acknowledged offset | the event position plus a small write-ahead log of *position → destination offset* for the events sent since the last commit. `committed()` lets it drop exactly the covered entries. |

The Zerobus sink (debezium/debezium-server#362) with this design:

```mermaid
sequenceDiagram
    participant C as Connector
    participant E as Engine
    participant S as Zerobus sink
    participant Z as Zerobus
    C->>E: event (op and source.sequence P)
    E->>S: BatchEvent (op and source.sequence P)
    S->>S: log P -> destination offset O
    S->>Z: ingest (offset O)
    E->>S: committed(id, stored offsets)
    S->>S: drop log entries covered by the commit
    Note over S,Z: after a crash
    C->>E: replayed event (same position P)
    S->>Z: last acknowledged offset A
    S->>S: P logged with O <= A, so skip
```

- `sourceKey()` and `isSnapshotOffset()` will go away. An event without a position will be written but not logged, so it stays at-least-once.
- The size-based retention of the log will go away too, because pruning is exact.
- The `tasks.max=1` restriction can be lifted. The sink keys positions by source partition, and the commit tells, per partition, what was stored.

### 4. Exposure

- **Embedded engine:** `source.sequence` in the change events, `ConnectorCallback#offsetsCommitted(CommittedOffsets)`, and `Builder#using(CommitParticipant)`.
- **Quarkus extensions:** `source.sequence` through `BatchEvent#record()`, an `OffsetsCommittedEvent` that carries `CommittedOffsets` (debezium/debezium-quarkus#106), and commit participants as CDI beans that the extension passes to `using(...)` (debezium/debezium-quarkus#108).
- **Debezium Server:** sinks will get both through the Quarkus extension.

### Implementation steps

The changes in debezium/debezium are one PR with a commit per step, debezium/debezium#8602, as the maintainers asked:

1. **Commit payload.** `offsetsCommitted(CommittedOffsets)` and `CommitTrackingOffsetStorageWriter` (debezium/dbz#3265).
2. **Event position core.** The `sequence` contract, and no sequence for snapshot and schema change events (debezium/dbz#3277).
3. **Connector positions.** One commit per connector, each with a restart test: PostgreSQL, MySQL and MariaDB, SQL Server, MongoDB, and Oracle (LogMiner, OLR, XStream), with the Oracle maintainers; then the others.
4. **Quarkus.** `OffsetsCommittedEvent` with `CommittedOffsets` (debezium/debezium-quarkus#106), and the docs of the event.
5. **Zerobus sink.** Use `op` and `source.sequence`, prune exactly on commit, and lift `tasks.max=1` (debezium/debezium-server#362, debezium/dbz#3266).
6. **Commit participants.** The `CommitParticipant` SPI, with checkpoint storage, carry-forward and restore in the engine, and its exposure in Quarkus (debezium/debezium-quarkus#108).
7. **Transactional sinks.** `TransactionalOffsetStore` and its writer, together with the Kafka and the JDBC offset stores, then Kafka transactions in the Kafka sink (debezium/dbz#1677), then the JDBC sink with its offsets in the target database, on top of step 6.

Steps 1–5 give idempotent sinks exactly-once and don't depend on step 6. Steps 6 and 7 can run in parallel with them.

## Backward Compatibility

- All new methods will be default methods. Connectors that don't fill `sequence` will publish no position, so their events will stay at-least-once, as today.
- The schemas don't change: `sequence` is already an optional field of every source schema. Its value changes: connectors that left it `null` fill it, snapshot reads and schema change events of PostgreSQL no longer have it, and the PostgreSQL array gets a third element, so a consumer that expects two elements must follow.
- The offset format won't change unless a commit participant stores a checkpoint. Checkpoint keys will use a reserved prefix and will be stripped before connectors read the offset.
- If a connector changes the elements of its sequence, old and new positions differ. A sink will then write the events replayed across the upgrade again, which means duplicates, never loss.
- `offsetsCommitted(CommittedOffsets)` will replace the no-argument `offsetsCommitted()` of an earlier version, which was never released.

## Testing

- **Per connector:** a restart test that stops in the middle of a transaction (or in the middle of a multi-row event), resumes, and checks that `op` and `source.sequence` of all events equal those of a run without a restart, with no duplicates and no missing positions. A negative check, the same test without the in-group counter, must fail with duplicate positions.
- **Engine:** the commit payload with several tasks on their own partitions; offsets marked during a flush; a canceled flush; a callback failure. For participants: the order of the steps, abort, carry-forward across a dropped-record commit, and restore after a restart with the file store. For transactional participants: a failure before `commit()` stores neither the data nor the offsets, and a second engine with the same transactional id is fenced.
- **Zerobus sink:** a crash in the middle of an OpenLogReplicator-like transaction, replayed from the middle, skips no event that was never sent.

## Rejected Alternatives

- **The sink parses source offsets** (what #362 does today). It needs per-connector and per-adapter knowledge in every sink, and breaks silently when a connector changes its offsets.
- **The sink skips replayed events by count.** A sink would store how many events it wrote after a commit and skip that many on restart. It depends on the source replaying exactly the same events in the same order. It skips the wrong events silently when filters, SMTs or the table list change between runs, or after an offset reset.
- **A header of its own.** `OffsetContext#getEventPosition()` and a `__debezium.event.position` header behind an `event.position.enabled` option, the first version of this document (debezium/dbz#3277). `source.sequence` already exists in every schema and already orders the events of PostgreSQL, so a second field for the same thing would make consumers choose. What it missed, such as the rows of a COPY, goes into `sequence` itself.
- **`EventMetadataProvider.getEventSourcePosition`.** It only feeds metrics, and it isn't unique: Oracle returns only `scn`.
- **`markBatchFinished()` returning a boolean.** This breaks existing `RecordCommitter` implementations, and a boolean can't tell what a shared flush stored.
- **The sink is the offset store.** The sink would implement the offset store and write the offsets with its data. Every sink would have to reimplement reading the offsets, which the engine needs before the sink starts, and the tooling that works on the offset store would not see them. It would also still need the commit boundary to know which offsets to store, since the tasks share one writer. Letting the existing Kafka and JDBC stores join the sink's transaction through their writers (2.3) gives the same atomicity, and the offsets stay serialized the way the store reads them.
- **A separate offset entry for sink checkpoints.** Writing it is not atomic with the source offset in the Redis and NATS stores.

## Risks

- **Commit latency.** Participants and callbacks will run under the commit lock. They should be short, and the docs will say so.
- **Flattening SMTs** remove `source`, and with it the position, unless they add `op` and `source.sequence` back. The design requires sinks to fail at start when such a transformation doesn't, and to count and warn about the streaming records without a position.
- **MySQL failover without GTIDs.** The binlog file and position of an event change on another server, so after a failover the replayed events get new positions and are written again: duplicates, not loss. With GTIDs the sequence survives a failover.
- **Zombie instances of a transactional sink.** Two engines writing with one transaction would break atomicity. Kafka fences them with the `transactional.id`. A JDBC participant needs the equivalent, for example a lock row taken in each transaction.

## Open Questions

Each question comes with what this document proposes. The maintainers can confirm it or choose otherwise.

1. @Naros, **the Oracle sequence.** Where the position comes from was settled in debezium/dbz#3277: `source.sequence`. For Oracle, the proposal is the elements in the table above. Is there an ordering worth promising, at least without RAC, and should the buffered LogMiner adapter use a value that doesn't depend on the captured tables, such as the row's `SEQUENCE#`? (asked in debezium/debezium#8602)
2. @jpechane, **the offset format and debezium/dbz#1677.** Proposal: checkpoints in the same offset entry, under `__debezium.commit.`, since it's the only layout that is atomic in every offset store. For debezium/dbz#1677, the Kafka sink would be a transactional participant (2.3) that shares its producer with the Kafka offset store. Does this fit the design discussed there?
3. @vjuranek, **delegating the offsets to the sink.** Proposal: the offset store joins the sink's transaction (2.3), rather than the sink replacing the offset store (see *Rejected Alternatives*). Participants would be registered on `DebeziumEngine.Builder`, so embedded engine users get them too, and the Quarkus extension would register its CDI beans through it. Is this the delegation you had in mind?
4. **Always or behind an option.** Settled in debezium/dbz#3277: connectors fill `sequence` always.
5. **MySQL and MariaDB with GTIDs.** Settled in debezium/dbz#3277: with a GTID the sequence is the GTID and the event and row within the transaction, which survives a failover but doesn't order the transactions, and the docs say so. Row events can still be split differently on another server, for example with another `binlog_row_event_max_size`, which would mean duplicates, not loss.
6. **Commit ids across restarts.** Proposal: no. An idempotent participant would recognize its state through the restored checkpoint, and a transactional one through its transaction, which is committed or aborted as a whole. Ids only order the commits of one engine run.

## References

- debezium/dbz#3265: sink state stored with the offsets
- debezium/dbz#3277: connector-published event position
- debezium/dbz#1677: exactly-once for the Kafka sink
- debezium/dbz#3266, debezium/debezium-server#362: exactly-once for the Zerobus sink, and the review that started this design
- debezium/debezium#8602: the changes in debezium/debezium, one commit per step
- [KIP-618: Exactly-Once Support for Source Connectors](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors)
- [Kafka Connect `SinkTask#preCommit`](https://kafka.apache.org/39/javadoc/org/apache/kafka/connect/sink/SinkTask.html)
- [Flink: end-to-end exactly-once with two-phase commit](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)
- [PostgreSQL logical decoding concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Debezium exactly-once delivery](https://debezium.io/documentation/reference/stable/configuration/eos.html)
