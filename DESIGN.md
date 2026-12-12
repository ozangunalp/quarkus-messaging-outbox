# Key design decisions

This file records the decisions behind Quarkus Messaging Outbox and the reasons for them. 
The user documentation in `docs` describes how to use the extension.

## Scope

- **Guarantee: atomic writes, at-least-once delivery.** No message for a rolled-back transaction, no lost message for a committed one. Duplicates are possible after a crash between the broker ack and delete, and they carry the same outbox id. On Kafka, the transactional delivery makes delivery exactly-once for `read_committed` consumers (see below).
- **Quarkus 4 and SmallRye Reactive Messaging 5 only.** The extension relies on the three-argument `EmitterFactory.createEmitter(configuration, bufferSize, channelConfig)`, new in 5.0, to read `outbox.*` keys from the channel configuration. It needs no change in Quarkus or SmallRye.
- **Quarkiverse, not Quarkus core.** Moving later mostly changes coordinates and packages.

## API

- **`OutboxEmitter<T>` on a normal outgoing channel.** It has the same send methods as `MutinyEmitter`, and the channel keeps its connector configuration. The outbox settings sit under `mp.messaging.outgoing.<channel>.outbox.`.
- **Completion means stored, not delivered.** The `Uni` completes once the record is written in the caller's transaction, and the message's ack is called then.
- **A transaction is required by default.** Without one, `send` fails, unless `require-transaction=false`.
- **Two modes.**
  - `transactional` (the default) always stores.
  - `optimistic` sends directly, and stores only what the broker has not acked when the transaction commits. Its ordering is always `none`. It replaced `fallback`, which stored on nack or timeout outside the transaction and so could lose a message on a crash; `fallback` stays as a deprecated alias.
- **The key is a `String`.** It drives `ordering=key` and is passed to the broker as its ordering key. A typed Kafka key is preserved by the Kafka converter, not by the store.
- **The payload type comes from the injection point.** It is captured at build time, which also registers the type for reflection in native mode.

## Modules

The SPI, the stores, the mapper, the connectors and the record sources are separate modules: `core/runtime-spi`, `extensions/stores/*`, `extensions/mappers/jackson`, `extensions/connectors/*`, `extensions/sources/debezium`. Each one activates through conditional dependencies, so an application pulls in only what it uses, and a reactive application doesn't get JTA or Agroal.

## Data model

- **One shared table for all channels, `outbox_record`.** Per-channel tables would need an entity class per channel.
- **`seq` is the primary key and an identity column. `outbox_id` is a unique UUID.**
  - JPA can only generate the identifier.
  - Identity values are assigned at insert, whereas Hibernate's sequence generators hand out blocks per instance, which breaks `seq` ordering across instances.
  - The UUID is the id consumers see.
- **`headers` is JSON in a text column, read as a `Map<String, Object>`.** It holds the connector metadata needed to rebuild the message.
- **A lease table, `outbox_lease`, with one row per ordered channel.** It records the holder and its expiry.
- **Both table names are build-time settings.** They are applied by renaming the mapped tables when Hibernate builds its metadata, with no generated classes or XML.
- **The DDL is shipped, not migrated.** Scripts for PostgreSQL and MySQL live in the docs, and `OutboxSchemaValidationTest` checks them with Flyway and Hibernate `validate`.

## Metadata and serialization

- **The mapper handles only the payload.** `OutboxRecordMapper` turns the payload into bytes and back; Jackson is the default and can be replaced.
- **`OutboxMetadataConverter` instead of `OutgoingInterceptor` bridges.**
  - Each connector's converter, selected by `@Identifier`, extracts the metadata at write time and restores it at relay time.
  - Interceptor bridges don't see relay-emitted messages. The converter round-trips the metadata through the record instead.
  - Converters exist for Kafka, AMQP and RabbitMQ.
- **Tracing is a cross-cutting converter.** It stores `traceparent` and restores it, so the send span links to the business request.
- **Channel configuration is not stored.** The topic, the serializers and the connector defaults apply when the relay sends. Only explicit per-message metadata is stored.
- **The outbox id reaches consumers as a broker header**, `outbox-id` on Kafka. It is stable across retries, so consumers can deduplicate on it.
- **The emitter assigns the outbox id**, right after the mapper builds the record and before anything reads it: the direct send in optimistic mode, the converters, the store. The application can choose it with `OutboxMetadata.withId`. Mappers used to generate it, which the SPI never said, so a custom mapper that did not left direct sends without an id and let the store generate a different one.
- **Artemis duplicate detection.** The AMQP converter always sets `_AMQ_DUPL_ID` to the outbox id, unless the application set it. The property is harmless on non-Artemis brokers and gives Artemis users dedup for free.

## Architecture

The outbox has three layers: **write**, **relay**, and **delivery**.

Application
    │
    ▼
OutboxEmitter ──persist──▶ OutboxStore (Hibernate ORM / Reactive)
    │                           │
    │ afterCommit signal        │ claim / delivered / retry / park
    ▼                           ▼
OutboxRelay ◄──records── OutboxRecordSource (Polling / Debezium)
    │
    ▼
Dispatcher ──ordering──▶ KeyGroup(s)
    │                      │
    │◄────ack/nack─────────┘
    ▼
OutboxDelivery ──────────▶ Broker

**Write side.** OutboxEmitter serializes the message via OutboxRecordMapper, assigns the outbox ID, extracts connector metadata via OutboxMetadataConverters, and persists the record through OutboxStore in the caller's transaction. After commit, it signals the relay.

**Relay.** OutboxRelay owns a Vert.x context and orchestrates two SPIs:

- An OutboxRecordSource that supplies committed records (the default polls the outbox table with SELECT ... FOR UPDATE SKIP LOCKED; the Debezium source reads the transaction log).
- A Dispatcher that orders records through KeyGroups (strict: one group for the channel, key: one per key, none: no groups), maps them to messages, and sends them through the delivery.

**Delivery (this branch).** OutboxDelivery is the new SPI that decouples how records reach the broker from the dispatcher's ordering and retry logic.

**Before this branch**

The dispatcher called MultiEmitter.emit(message) directly — the channel's connector did the actual send. This worked but couldn't support transactional sends, because the connector owns the producer and each message is an independent send.

**What the branch adds**

1. **Delivery SPI (OutboxDelivery + OutboxDeliveryContext).** The dispatcher now calls delivery.send(record, message) instead of emitter.emit(). The default ChannelDelivery does exactly what happened before. A custom delivery, selected by outbox.relay.delivery=<identifier>, can bypass the connector entirely.

The delivery has a lifecycle — open() before the first send (returns seqs the destination already has, so the dispatcher skips them), close() on shutdown or lost access — and an optional batch mode: batched(), hasRoomFor(), commit(), abort().

2. **Batch mode in the Dispatcher.** When the delivery is batched, acks are tentative: the record moves into an open batch and its group advances via KeyGroup.headSent(). The batch commits atomically when nothing is in flight. A nack or failed commit aborts via delivery.abort() and rewinds all batch records into their groups via KeyGroup.rewind(). Only the nacked record counts an attempt. A failed commit whose outcome is unknown reopens the delivery to learn what went through.

3. **KafkaTransactionalDelivery (@Identifier("kafka-transactional")).** It builds its own KafkaProducer with transactional.id, sends records inside a Kafka transaction, and commits the batch together with a progress record on a compacted topic (key = transactional id, value = the delivered seqs: a version byte, the first seq as a long, then the gaps as varints). On open(), it reads the latest progress record to build the skip set. On abort(), it recreates the producer to start clean. The SequentialExecutor ensures lifecycle ops (open/commit/abort/close) run one at a time on a worker thread, while sends run on the relay context.

4. **Outbox ID assignment + Artemis dedup.** The emitter now assigns the outbox ID (instead of the mapper), and OutboxMetadata.withId() lets applications choose it. The AMQP converter always sets _AMQ_DUPL_ID for Artemis duplicate detection, unless the application set it.

Where each piece lives

┌────────────────┬─────────────────────────────┬──────────────────────────────────────────────────────────────────────────┐
│     Layer      │           Module            │                               Key classes                                │
├────────────────┼─────────────────────────────┼──────────────────────────────────────────────────────────────────────────┤
│ SPI            │ core/runtime-spi            │ OutboxDelivery, OutboxDeliveryContext, OutboxStore, OutboxRecordSource   │
├────────────────┼─────────────────────────────┼──────────────────────────────────────────────────────────────────────────┤
│ Core runtime   │ core/runtime                │ Dispatcher, KeyGroup, OutboxRelay, ChannelDelivery, OutboxEmitterFactory │
├────────────────┼─────────────────────────────┼──────────────────────────────────────────────────────────────────────────┤
│ Kafka delivery │ extensions/connectors/kafka │ KafkaTransactionalDelivery, SequentialExecutor                           │
├────────────────┼─────────────────────────────┼──────────────────────────────────────────────────────────────────────────┤
│ AMQP dedup     │ extensions/connectors/amqp  │ AmqpOutboxMetadataConverter                                              │
├────────────────┼─────────────────────────────┼──────────────────────────────────────────────────────────────────────────┤
│ Stores         │ extensions/stores/*         │ HibernateOrmOutboxStore, HibernateReactiveOutboxStore (bulk delivered)   │
└────────────────┴─────────────────────────────┴──────────────────────────────────────────────────────────────────────────┘

## Write side

- **The record is written through the caller's session, in the caller's transaction.**
- **After commit, the relay is signalled.**
  - The Hibernate ORM store registers a JTA synchronization.
  - Hibernate Reactive has no commit hook, so its store signals after `signal-delay`, and the poll timer covers the rest.
- **Under reactive `@Transactional`, the reactive store writes with the injected `Mutiny.Session`.** The interceptor owns the transaction, and `sf.withSession` would close its connection (HR000090).
  - The store detects the interceptor through its context marker, `TransactionalInterceptorBase.TRANSACTIONAL_METHOD_KEY`.
  - quarkus-reactive-transactions has no public API for "is a transaction active" or for an after-commit callback.
- **`remove-after-insert` supports external CDC.** The record is deleted in the transaction that inserts it, so the table stays empty and the insert stays in the transaction log. This requires `relay.enabled=false`.

## Optimistic mode

- **The decision is taken at the last moment of the commit.** The Hibernate ORM store registers a plain JTA synchronization through the `TransactionManager`, not an interposed one: plain synchronizations run `beforeCompletion` before interposed ones, so the record is written before Hibernate flushes. The identity key makes the insert run at once in any case. `HoldingStore` exposes this as `hookCommit`, and stores without completion callbacks return `false`.
- **The commit waits a little.** `ack-wait` (50 ms) bounds the wait for the outcome. It trades commit latency against rows written: with a broker that acks within it, nothing is written.
- **No outcome writes the record held, not for the relay.** The record is claimed by a holder id of the emitter, distinct from the relay's, and the claim is renewed every `lease-duration / 3`. An ack deletes the record and a nack releases it. Writing it unclaimed, as fallback did, made every slow ack a duplicate. A crash lets the claim expire, and the relay sends the record: a duplicate at worst, never a loss.
- **A hold is a claim with an owner of its own.** Its owner starts with `hold-`, so taking over a channel's lease, which clears the relay claims of the previous owner, leaves holds alone. Holds are keyed by `seq`, the store's own key, like the batched delivery's `delivered(seqs)`, which leaves the public outbox ID free to change type. The store methods live in `HoldingStore`, which optimistic mode requires at startup, together with the polling source: a source reading the transaction log ignores claims.
- **Ending a hold matches only an unexpired claim of the holder.** Once a hold has expired the relay may own the record, and ending the hold must not touch it. The emitter retries a failed end at each renewal until the hold expires. Under Hibernate Reactive this covers an outcome that arrives before the caller's commit.
- **`max-hold` caps a hold.** A connector that never acks would otherwise keep the record from the relay forever. The default, 3 minutes, sits above the Kafka producer's default delivery timeout, after which it nacks.
- **A rollback after an ack is reported, not prevented.** The broker cannot take the message back. The `OptimisticRollbackHandler` is called once the outcome is known, on a worker thread. Only JTA tells the emitter that the transaction rolled back.
- **Without a commit hook, `send()` waits.** With Hibernate Reactive or without a transaction, the emitter waits `ack-wait` in `send()` and decides there, on the caller's Vert.x context, where a reactive transaction lives.

## Relay

- **One relay per channel, as the channel's publisher.** The connector subscribes to it like any emitter.
- **One path to the broker.** The commit signal only triggers the normal claim query. Immediate dispatch and recovery polling can't send the same record twice, and both follow the ordering rules.
- **Records come from an `OutboxRecordSource` SPI.**
  - Polling is the default source; `outbox.relay.source` selects another by `@Identifier`.
  - The relay gives a source its timers and moves the Unis it returns back onto its own context.
  - `Listener.failed` reports a failure: the relay marks the channel DOWN in health, closes the source and restarts it with backoff.
- **The dispatcher owns ordering, retries and parking.** The source contract states when released records may be handed out again. Moving the per-key retry rule into the dispatcher was rejected, because one stuck key could then starve the others.
- **Nacks retry with exponential backoff and jitter.** After `max-attempts` (by default never), the record is parked as `FAILED`.
- **Warnings without noise.** The first nack and every 10th are logged at WARN, naming what waits behind the record, and so is a park. Other nacks are logged at DEBUG.

## Ordering and several instances

- **Three modes, all in version 1.**
  - `strict` has one record in flight per channel.
  - `key` has one record in flight per key, with keys in parallel up to `max-in-flight`.
  - `none` runs records in parallel, and all instances compete with skip-locked claims.
- **In ordered modes, one relay holds the channel lease.** Its in-memory state is then the only dispatch state. A failing record is retried in place, and nothing behind it overtakes it.
- **Fencing by owner, not by epoch.** Every claim locks the lease row (`PESSIMISTIC_READ`) and checks the owner in the same transaction. A relay that lost the lease can't claim, and a takeover waits for a claim in progress.
- **A takeover clears the previous holder's claims.** `holdLease(lease, acquire)` does this in the acquiring transaction. Otherwise the records behind the claimed ones would be sent first.
- **Claims are leases too.** A live relay renews its claims. Claims of a dead instance expire after `lease-duration`.

## Delivery SPI (experimental)

- **`OutboxDelivery` decouples how records reach their destination.** The default `ChannelDelivery` forwards to the channel's connector through its `MultiEmitter`, exactly as the dispatcher did before. A custom delivery, selected by `outbox.relay.delivery` and `@Identifier`, can send directly to a broker.
- **An open gate.** After a start or restart, the dispatcher calls `delivery.open()` before the first send. Records accepted meanwhile are held. `open()` returns the seqs the destination already has; those records are settled through the source instead of sent.
- **Lifecycle on the relay.** The relay closes the delivery on lost access, shutdown, and source failure. After a close, the dispatcher's gate resets; the next `accept()` triggers a new `open()`.
- **Batch mode.** When `delivery.batched()` returns `true`, acks are tentative: the record moves into an open batch and its group advances to the next record. The batch commits atomically when nothing is in flight. A nack or a failed commit aborts the batch and rewinds all its records into their groups in seq order; only the nacked record counts an attempt. A failed commit retries the whole batch after backoff.
- **Recovery.** After `open()`, if the skip set is non-empty, `store.delivered(seqs)` deletes those records before the first commit. This prevents duplicates when the previous producer committed to the broker but died before deleting from the outbox.

## Debezium record source (experimental)

- **Built on the Debezium embedded engine, as an `OutboxRecordSource`.** It sends through the same dispatcher and connector as polling, so ordering, retries and channel configuration behave the same.
- **It reads in commit order and doesn't poll.**
- **It holds the channel lease, so a channel's slot has one reader.**
- **The engine moves past a batch only when all its records are settled.**
- **Offsets are kept in memory.** At start, the source snapshots the pending rows in `seq` order and then streams. The table remains the source of truth, so no offset store is needed.
- **Defaults come from `quarkus.datasource.db-kind`, for PostgreSQL or MySQL.** The application adds its database's connector, and startup fails with a clear message if it's missing.
- **JVM only.**

## External CDC

- **`relay.enabled=false` leaves the table to another process,** for example Debezium on Kafka Connect.
- **No Reactive Messaging connector runs on this path.** Channel configuration and the per-message metadata in `headers` don't apply. With the outbox event router, `route.by.field=channel` gives topics named after channels.

## Exactly-once into Kafka (experimental)

- **`KafkaTransactionalDelivery`, `@Identifier("kafka-transactional")`.** Selected by `outbox.relay.delivery=kafka-transactional`. Requires `ordering=strict` or `ordering=key`; `mode=optimistic` is rejected at startup.
- **One `transactional.id` per channel**, defaulting to `${quarkus.application.name}-outbox-<channel>`. The producer epoch fences a stale holder, like the channel lease does for the polling source.
- **The lease decides, fencing enforces.** The lease says which instance should relay the channel; fencing stops an instance that lost the lease but still runs from committing. This holds only because `open()` fences before it reads: `initTransactions()` completes, aborting a stale holder's open transaction, before the progress is read. Reading first would let the stale holder commit between the read and the fencing, and its records would be missing from the skip set.
- **Progress on a compacted topic.** Each committed batch sends a progress record (key = `transactional.id`, value = delivered seqs encoded as version byte, first seq as a long, then gaps as varints) to a compacted topic (default: `<transactional.id>-progress`), in the same transaction. The batch size is bounded by `outbox.kafka.progress.max-bytes` (default 4000). It replaced consumer group offsets (`sendOffsetsToTransaction`), whose `ConsumerGroupMetadata` constructor is deprecated, whose metadata was limited to 4,096 bytes, and whose offsets expired with the group after `offsets.retention.minutes`.
- **One progress topic per channel.** The read waits for the transactions open on the topic (below), so on a shared topic a relay that crashed mid-commit stalls the others' recovery, up to its transaction timeout. On the channel's own topic the only producer is the channel's, whose open transaction `initTransactions()` has just aborted, and the latest record is the last one. A wrong progress also makes the relay delete records it never sent, so only the channel should write it: the per-channel topic keeps the isolation the per-channel consumer group had. Channels can still share a topic by setting it.
- **On `open()`**, the delivery creates a producer, whose `initTransactions()` fences any other holder of the `transactional.id` and aborts its open transaction. It then reads the latest progress record for the key and returns the decoded seqs as the skip set. The dispatcher deletes those seqs from the outbox before committing a new batch. If the progress cannot be read, `open()` fails and the relay retries: an empty set would send the last batch again, and a stale one too.
- **The read ends at the high watermark, sampled once after the fencing, and waits for what is open below it.** A `read_committed` read stops at the last stable offset, which an open transaction on the partition holds back, another channel's on a shared topic. Stopping there would hide a progress committed after that transaction began, and send the last batch again. So the read goes on until its position reaches the sampled high watermark E: it waits for the transactions open below E to end, and a transaction begun after the sample starts at or above E and cannot hold it back. Comparing the last stable offset with the high watermark first was stronger than needed, and on a busy shared topic two samples might never agree. On the channel's own topic nothing is open: `initTransactions()` has just aborted the channel's transaction.
- **The read searches backwards.** Compaction never cleans the segment being written, so a read from the beginning would scan every progress record of the last segment, for every channel. The delivery reads windows of 64 offsets below E, four times larger each time, and stops at the first window that holds its key. It reads each window until its end, and fails after 30 seconds without headway, or when a seek falls below the log start (`auto.offset.reset=none`): a partial read would give a stale skip set. A missing topic is created compacted, with one partition and `segment.ms` of one hour; an existing one must be `compact` only, since `compact,delete` deletes an idle channel's progress after the retention time.
- **A failed commit has an unknown outcome**, since a commit that timed out may have gone through. The batch is not resent blindly: the dispatcher opens the delivery again after a backoff, and the progress tells which records Kafka has.
- **Records are acked once the producer has them**, so a batch is sent without waiting for each record, also under strict ordering: the idempotent producer keeps the order per partition. A send that fails is reported by `commit()` as a `SendFailedException`, and the dispatcher counts an attempt for that record, or parks it, and aborts the batch.
- **The channel's serializers and producer properties apply**, as with the SmallRye Kafka sink: `key.serializer` (`StringSerializer` by default) and `value.serializer`, configured with the channel's attributes.
- **The producer's lifecycle runs on one sequential executor**: open, commit, abort and close never overlap, so a close after a lost lease cannot close the producer of the next open.
- **Consumers need `isolation.level=read_committed`** to see only committed records.
- **The channel's own sink stays idle.** The delivery bypasses the SmallRye Kafka connector and writes directly with its own `KafkaProducer`, because the producer must follow the lease: it is created after the lease is won and replaced after a fencing.
- **`transaction.timeout.ms` should be less than `lease-duration`** so a timed-out transaction does not hold the lease.

## Known limits

- **`seq` is assigned at insert, not at commit.** With the polling source, two overlapping transactions can be delivered out of commit order. The Debezium source has the same limit, but only for records already pending when it starts.
- **No ack timeout.** A message that is never acked or nacked stays in flight, and its claim is renewed.
- **Tested on PostgreSQL and MySQL only.**
- **No metrics or Dev UI card yet.**

## Future work

- **Commit-order sequencing.** These options are opt-in, because each one costs throughput or ties the extension to PostgreSQL:
  - a commit-time advisory lock on PostgreSQL (a deferred trigger);
  - a per-channel counter row, on any database;
  - an `xmin` visibility horizon on PostgreSQL.
- **A consumer inbox.** Consumers would store processed outbox ids in the same transaction as their own changes. It works with every broker.
- **Upstream follow-ups.**
  - quarkus-reactive-transactions: a public "transaction active" check and an after-commit hook that tells a commit from a rollback.
  - SmallRye: the payload type on `EmitterConfiguration`, and `@Keyed` on fields.
