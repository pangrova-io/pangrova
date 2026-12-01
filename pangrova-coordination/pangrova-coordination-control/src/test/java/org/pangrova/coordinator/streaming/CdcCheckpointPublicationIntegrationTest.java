package org.pangrova.coordinator.streaming;

import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.exception.JournalWriteException;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;
import org.pangrova.streaming.cdc.BoundCdcPageSinkWriter;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcRangeIngestor;
import org.pangrova.streaming.cdc.CdcTaskRange;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.value.TypedRow;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Iceberg JDBC catalog, Parquet CDC writes and PostgreSQL checkpoint recovery; source records are local fixtures. */
class CdcCheckpointPublicationIntegrationTest extends ContainerTestBase {
    private static final String CATALOG = "lake";
    private static final String TENANT = "cdc-tenant";
    private static final String OWNER = "cdc-coordinator";
    private static final QualifiedTableName TARGET = new QualifiedTableName(CATALOG, "raw", "events");
    private static final SchemaTableName TABLE = new SchemaTableName("raw", "events");
    private static final TopicPartitionOffset PARTITION = new TopicPartitionOffset("orders", 0);
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "value", Types.IntegerType.get()));
    private static final Schema DELETE_SCHEMA = new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("raw"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
    };
    @TempDir Path warehouse;

    @Test
    void originalCommittedRangesRecoverAfterLostAcknowledgement() throws Exception {
        verify((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    @Test
    void actualAcceptedRangesAdvanceQualifiedWatermarkAndUnknownTimesBlockIt() throws Exception {
        verifyQualifiedWatermark((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verify(PGSimpleDataSource db, Path warehouse) throws Exception {
        verify(db, warehouse, false);
    }

    static void verifyQualifiedWatermark(PGSimpleDataSource db, Path warehouse) throws Exception {
        verify(db, warehouse, true);
    }

    private static void verify(PGSimpleDataSource db, Path warehouse, boolean qualified) throws Exception {
        var name = "cdc-checkpoint-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var worker = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var sinks = new IcebergPageSinkProvider(worker);
            appendInitial(metadata, sinks);
            table.refresh();
            long original = table.currentSnapshot().snapshotId();
            var states = new JdbcStreamStateStore(db);
            var stream = stream(qualified);
            assertThat(states.createState(stream)).isTrue();
            var offsetStore = new JdbcStreamOffsetStore(db);
            Optional<CdcWatermarkPolicy> enrollment = qualified
                    ? Optional.of(new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5),
                            inventory(stream.sourceProvider(), 0))) : Optional.empty();
            enrollment.ifPresent(policy -> offsetStore.enrollWatermarkPolicy(stream, policy));
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var anchors = new JdbcExecutionAnchorStore(db);
            var first = stage(metadata, sinks, stream, anchors, "first", 0, 3, enrollment, List.of(
                    """
                    {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                     "ts":1800000000000,
                     "data":[{"id":4,"region":"y","value":5},{"id":2,"region":"q","value":9}],
                     "old":[{"id":1,"region":"x","value":4},{"region":"x","value":8}]}
                    """,
                    """
                    {"type":"DELETE","database":"raw","table":"events","es":1700000001000,
                     "data":[{"id":3,"region":"x","value":6}]}
                    """));
            assertThat(first.ingest().rangeEvidence()).singleElement().satisfies(evidence -> {
                assertThat(evidence.consumedRecords()).isEqualTo(2);
                assertThat(evidence.decodedEnvelopes()).isEqualTo(3);
                assertThat(evidence.missingEventTimes()).isZero();
                assertThat(evidence.earliest()).contains(Instant.ofEpochMilli(1700000000000L));
                assertThat(evidence.latest()).contains(Instant.ofEpochMilli(1700000001000L));
            });
            assertThat(first.intent().cdcSource().watermarkPolicy().isPresent()).isEqualTo(qualified);
            assertThat(journal.recordIntent(first.intent())).isEqualTo(WriteCommitState.PENDING);
            assertThatThrownBy(() -> offsetStore.acknowledgeCommitted(stream, first.intent().commitFingerprint()))
                    .hasMessageContaining("No exact committed CDC receipt");
            assertThat(offsetStore.loadOffsets(stream.streamName())).isEmpty();
            assertThat(journal.findCdcCheckpoint(TENANT, stream.streamName(), stream.checkpointId())
                    .orElseThrow().cdcSource()).isEqualTo(first.intent().cdcSource());
            // An independent replay cannot turn the original observed receipt into unknown evidence.
            var withoutEvidence = withoutEventTime(first.intent());
            assertThatThrownBy(() -> new JdbcWriteCommitJournal(db).recordIntent(withoutEvidence))
                    .isInstanceOf(JournalWriteException.class).hasMessageContaining("Conflicting write commit intent");
            assertThat(new JdbcWriteCommitJournal(db).recordIntent(first.intent())).isEqualTo(WriteCommitState.PENDING);
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    SELECT j.cdc_event_time_evidence = r.cdc_event_time_evidence
                    FROM write_commit_journal j JOIN write_commit_receipts r USING(query_id)
                    WHERE query_id = ?
                    """)) {
                statement.setString(1, first.intent().queryId());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getBoolean(1)).isTrue();
                }
            }
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    UPDATE write_commit_journal SET cdc_event_time_evidence=NULL WHERE query_id=?
                    """)) {
                statement.setString(1, first.intent().queryId());
                assertThatThrownBy(statement::executeUpdate).isInstanceOf(java.sql.SQLException.class)
                        .hasMessageContaining("CDC event-time evidence is immutable");
            }
            assertThatThrownBy(() -> new CdcWriteCommitCoordinator(journal,
                    intent -> publish(metadata, journal, first, intent), (source, fingerprint) -> {
                        // The catalog and journal have committed; the acknowledgement I/O did not complete.
                        assertThat(journal.findCdcCheckpoint(TENANT, stream.streamName(), stream.checkpointId())
                                .orElseThrow().state()).isEqualTo(WriteCommitState.COMMITTED);
                        throw new IllegalStateException("fixture acknowledgement unavailable");
                    }).commit(first.intent())).hasMessageContaining("fixture acknowledgement unavailable");
            assertThat(offsetStore.loadOffsets(stream.streamName())).isEmpty();
            if (qualified) {
                assertThat(offsetStore.watermarkSnapshot(stream).orElseThrow().currentFrontier()).isEmpty();
            }
            var independentlyOpenedJournal = new JdbcWriteCommitJournal(db);
            assertThatThrownBy(() -> new CdcWriteCommitCoordinator(independentlyOpenedJournal,
                    intent -> { throw new AssertionError("Committed exact receipt must not republish"); },
                    (source, fingerprint) -> {
                        first.plan().requireCommittedSource(source);
                        assertThat(first.plan().endOffsets()).containsExactlyEntriesOf(Map.of(PARTITION, 3L));
                        throw new IllegalStateException("fixture acknowledgement still unavailable");
                    }).commit(first.intent())).hasMessageContaining("fixture acknowledgement still unavailable");
            assertThat(offsetStore.loadOffsets(stream.streamName())).isEmpty();
            table.refresh();
            long published = table.currentSnapshot().snapshotId();
            assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
            assertThat(read(table, original)).containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6");
            assertThat(read(table, published)).containsExactlyInAnyOrder("4:y:5", "2:q:9");

            // The original receipt must survive redo retirement and independent repository reconstruction.
            journal.acknowledgeNoDeferredWork(first.intent().commitFingerprint());
            journal.purge(first.intent().queryId());
            assertThat(journal.getEntry(first.intent().queryId())).isEmpty();
            var replacement = stream.withReacquisition("replacement-maintenance-owner");
            states.saveStateIfEpoch(replacement, stream.epoch());
            var recoveredJournal = new JdbcWriteCommitJournal(db);
            var recoveredOffsets = new JdbcStreamOffsetStore(db);
            var checkpoint = recoveredJournal.findCdcCheckpoint(TENANT, stream.streamName(), stream.checkpointId())
                    .orElseThrow();
            assertThat(checkpoint.commitFingerprint()).isEqualTo(first.intent().commitFingerprint());
            assertThat(checkpoint.cdcSource()).isEqualTo(first.intent().cdcSource());
            assertThat(recoveredJournal.getReceipt(first.intent().queryId()).orElseThrow().cdcSource())
                    .isEqualTo(first.intent().cdcSource());
            assertThat(checkpoint.cdcSource().eventTimeEvidence()).isPresent();
            assertThat(checkpoint.cdcSource().eventTimeEvidence().orElseThrow().sourceFormat()).isEqualTo("canal-json");
            assertThat(checkpoint.cdcSource().eventTimeEvidence().orElseThrow().ranges()).singleElement()
                    .satisfies(evidence -> {
                        assertThat(evidence.decodedEnvelopes()).isEqualTo(3);
                        assertThat(evidence.earliest()).contains(Instant.ofEpochMilli(1700000000000L));
                        assertThat(evidence.latest()).contains(Instant.ofEpochMilli(1700000001000L));
                    });
            assertThat(checkpoint.cdcSource().ranges()).containsExactly(
                    new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 3));
            assertThatThrownBy(() -> recoveredOffsets.acknowledgeCommitted(stream, checkpoint.commitFingerprint()))
                    .isInstanceOf(org.pangrova.common.exception.StaleEpochException.class);
            assertThat(recoveredOffsets.acknowledgeCommitted(replacement, checkpoint.commitFingerprint()))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 3L));
            assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, checkpoint.commitFingerprint()))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 3L));
            if (qualified) {
                assertThat(recoveredOffsets.watermarkSnapshot(replacement).orElseThrow().currentFrontier())
                        .contains(Instant.ofEpochMilli(1700000001000L).minusSeconds(5));
            } else {
                assertThat(recoveredOffsets.watermarkSnapshot(replacement)).isEmpty();
            }
            var second = stage(metadata, sinks, replacement, anchors, "second", 3, 5, enrollment, List.of(
                    """
                    {"type":"INSERT","database":"raw","table":"events","ts":1800000000000,
                     "data":[{"id":3,"region":"z","value":9},{"id":5,"region":"z","value":10}]}
                    """));
            assertThat(second.ingest().rangeEvidence()).singleElement().satisfies(evidence -> {
                assertThat(evidence.consumedRecords()).isEqualTo(1);
                assertThat(evidence.decodedEnvelopes()).isEqualTo(2);
                assertThat(evidence.missingEventTimes()).isEqualTo(2);
                assertThat(evidence.earliest()).isEmpty();
                assertThat(evidence.latest()).isEmpty();
            });
            new CdcWriteCommitCoordinator(recoveredJournal,
                    intent -> publish(metadata, recoveredJournal, second, intent),
                    (source, fingerprint) -> {
                        second.plan().requireCommittedSource(source);
                        recoveredOffsets.acknowledgeCommitted(replacement, fingerprint);
                    }).commit(second.intent());
            var secondCheckpoint = new JdbcWriteCommitJournal(db).findCdcCheckpoint(TENANT, stream.streamName(),
                    stream.checkpointId()).orElseThrow();
            assertThat(secondCheckpoint.cdcSource()).isEqualTo(second.intent().cdcSource());
            assertThat(secondCheckpoint.cdcSource().eventTimeEvidence().orElseThrow().ranges()).singleElement()
                    .satisfies(evidence -> {
                        assertThat(evidence.missingEventTimes()).isEqualTo(2);
                        assertThat(evidence.earliest()).isEmpty();
                        assertThat(evidence.latest()).isEmpty();
                    });
            assertThat(recoveredOffsets.loadOffsets(stream.streamName())).containsExactlyEntriesOf(Map.of(PARTITION, 5L));
            // Replaying an older exact compact receipt cannot regress the current offset snapshot.
            assertThat(recoveredOffsets.acknowledgeCommitted(replacement, checkpoint.commitFingerprint()))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 5L));
            if (qualified) {
                var status = recoveredOffsets.watermarkSnapshot(replacement).orElseThrow();
                assertThat(status.state()).isEqualTo(CdcWatermarkSnapshot.State.BLOCKED_UNKNOWN);
                assertThat(status.currentFrontier()).isEmpty();
                assertThat(status.historicalFrontier()).contains(Instant.ofEpochMilli(1700000001000L).minusSeconds(5));
            }
            table.refresh();
            assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrder("4:y:5", "2:q:9", "3:z:9", "5:z:10");
            assertThat(read(table, published)).containsExactlyInAnyOrder("4:y:5", "2:q:9");
        }
    }

    private static JdbcCatalog openCatalog(PGSimpleDataSource db, Path warehouse, String name) {
        var config = new Configuration();
        config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        config.setBoolean("fs.file.impl.disable.cache", true);
        return (JdbcCatalog) CatalogUtil.buildIcebergCatalog(name, Map.of("type", "jdbc", "uri", db.getURL(),
                "warehouse", warehouse.toString(), "jdbc.user", db.getUser(),
                "jdbc.password", db.getPassword() == null ? "" : db.getPassword(), "jdbc.schema-version", "V1"), config);
    }

    private static void appendInitial(IcebergMetadata metadata, IcebergPageSinkProvider sinks) {
        var output = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, TABLE));
        byte[] fragment;
        try (var sink = sinks.createPageSink(ConnectorTransactionHandle.empty(), SESSION, output)) {
            sink.appendPage(new Page(List.of("id", "region", "value"), List.of(
                    TypedRow.builder().putLong("id", 1).putString("region", "x").putInt("value", 4).build(),
                    TypedRow.builder().putLong("id", 2).putString("region", "x").putInt("value", 8).build(),
                    TypedRow.builder().putLong("id", 3).putString("region", "x").putInt("value", 6).build())));
            fragment = sink.finishWithMetadata();
        }
        metadata.finishDistributedWrite(SESSION, output, List.of(fragment));
    }

    /** Independent raw Parquet oracle applies SDK-selected position deletes by their exact file identity. */
    private static List<String> read(Table table, long snapshot) throws Exception {
        List<String> rows = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                Set<Long> deleted = new HashSet<>();
                for (var delete : task.deletes()) {
                    try (var records = records(table, delete.path().toString(), DELETE_SCHEMA)) {
                        for (var record : records) {
                            if (record.get(0).toString().equals(task.file().path().toString())) {
                                deleted.add(((Number) record.get(1)).longValue());
                            }
                        }
                    }
                }
                try (var records = records(table, task.file().path().toString(), SCHEMA)) {
                    long position = 0;
                    for (var record : records) {
                        if (!deleted.contains(position++)) {
                            rows.add(record.getField("id") + ":" + record.getField("region")
                                    + ":" + record.getField("value"));
                        }
                    }
                }
            }
        }
        return rows;
    }

    private static CloseableIterable<Record> records(Table table, String path, Schema schema) {
        return Parquet.read(table.io().newInputFile(path)).project(schema)
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema)).build();
    }

    private record Staged(CdcTaskPlanner.CdcTaskPlan plan, IcebergOutputTableHandle output, WriteCommitEntry intent,
            org.pangrova.streaming.cdc.CdcRangeIngestResult ingest) {}

    private static Staged stage(IcebergMetadata metadata, IcebergPageSinkProvider sinks, StreamState stream,
            JdbcExecutionAnchorStore anchors, String batch, long start, long end,
            Optional<CdcWatermarkPolicy> enrollment, List<String> payloads) {
        var anchor = anchors.tryAcquire("cdc-" + batch, OWNER, UUID.randomUUID().toString(), Duration.ofMinutes(15))
                .orElseThrow();
        var handle = metadata.getTableHandle(SESSION, TABLE);
        var tableMetadata = metadata.getTableMetadata(SESSION, handle);
        var definitions = GeneratedColumnMetadataCodec.decode(tableMetadata.properties());
        var declaration = WriteDeclarationSnapshot.capture(TARGET, tableMetadata, definitions.toByteArray(), false);
        var permissions = CdcWriteAuthority.privileges(stream).stream().map(operation ->
                new DeferredAuthorizationScope.TablePermission(TARGET, Set.of(), operation, AuthorizedReadMode.NONE,
                        DeferredAuthorizationScope.PolicySnapshot.empty())).toList();
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var output = (IcebergOutputTableHandle) metadata.beginCdcMerge(SESSION, handle);
        var writePlan = new CdcWriteAuthority.CdcWritePlan(output, outputWire(output), receipt,
                new WriteAllocationIntent("MERGE", Map.of()));
        var reader = new FixtureReader(start, end, payloads, enrollment.map(policy ->
                inventory(stream.sourceProvider(), end)));
        var plan = CdcTaskPlanner.plan(stream, CdcTaskPlanner.SourceOffsets.observe(reader),
                writePlan, Map.of(PARTITION, start), 100L, 100L, 1, attempt(anchor),
                SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(SESSION.getUser()).build(),
                StageResourceGrant.newBuilder().setGrantId("cdc-grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).build(), System.currentTimeMillis() + 60_000L,
                output.tableUuid(), output.baseSnapshotId());
        assertThat(plan.tasks()).hasSize(1);
        var ranges = plan.tasks().get(0).getCdcIngest().getRangesList().stream().map(range ->
                new CdcTaskRange(range.getTopic(), range.getPartition(), range.getStartOffset(), range.getEndOffset())).toList();
        var spec = new CdcRangeIngestSpec(stream.streamName(), stream.checkpointId(), ranges,
                10, Duration.ofMillis(1), Duration.ofSeconds(5));
        var workerOutput = new IcebergOutputHandleCodec();
        var actualOutput = workerOutput.deserialize(workerOutput.codecVersion(), workerOutput.serialize(output));
        var actual = new CdcRangeIngestor(spec, reader,
                org.pangrova.streaming.cdc.CdcRecordConverterRegistry.discover(
                        CdcCheckpointPublicationIntegrationTest.class.getClassLoader()).get(stream.sourceFormat()),
                new BoundCdcPageSinkWriter(sinks, SESSION, actualOutput), () -> false).ingest();
        assertThat(actual.consumedRecordCount()).isEqualTo(payloads.size());
        var intent = CdcWriteIntentFactory.create(anchor.executionId(), stream, SESSION, writePlan,
                plan.sourceWithEventTime(stream, actual.rangeEvidence(), enrollment, reader.exactInventory()),
                actual.commitFragments(), output.baseSnapshotId(), System.currentTimeMillis(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
        return new Staged(plan, output, intent, actual);
    }

    private static WriteCommitEntry withoutEventTime(WriteCommitEntry original) {
        var source = original.cdcSource();
        var unknown = new CdcSourceCommitIdentity(source.streamId(), source.sourceEpoch(), source.ranges(),
                Optional.empty(), Optional.empty());
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(original.queryId(),
                original.tenantId(), original.catalogName(), original.tableName(), original.writeMode(),
                original.baseSnapshotId(), original.writeOutputBinding(), original.principal(),
                original.authorizationReceipt(), original.copyFile(), unknown), original.fragments());
        return new WriteCommitEntry(original.queryId(), original.catalogName(), original.tableName(),
                WriteCommitState.PENDING, original.timestampMs(), original.fragments(), original.writeMode(),
                fingerprint, original.tenantId(), original.principal(), original.authorizationReceipt(),
                original.baseSnapshotId(), original.writeOutputBinding(), fingerprint, original.ownerId(),
                original.ownerIncarnation(), original.executionFencingToken(), null, original.copyFile(), unknown);
    }

    private static void publish(IcebergMetadata metadata, JdbcWriteCommitJournal journal, Staged staged,
            WriteCommitEntry intent) {
        assertThat(journal.getEntry(intent.queryId()).orElseThrow().cdcSource()).isEqualTo(intent.cdcSource());
        var source = intent.cdcSource();
        assertThat(journal.findCdcCheckpoint(TENANT, source.streamId(), source.sourceEpoch()).orElseThrow().state())
                .isEqualTo(WriteCommitState.PENDING);
        metadata.finishDistributedWrite(SESSION, staged.output(), intent.fragments(), intent.commitContext());
    }

    private static WriteOutputBinding outputWire(IcebergOutputTableHandle output) {
        var codec = new IcebergOutputHandleCodec();
        byte[] bytes = codec.serialize(output);
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(bytes))
                        .setPayloadChecksum(ProtocolChecksums.sha256(bytes)).addAllWriteColumnNames(
                                List.of("id", "region", "value")))).build();
    }

    private static TaskAttemptId attempt(ExecutionAnchor anchor) {
        return TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId()).setTaskId(anchor.executionId() + "-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(anchor.fencingToken())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken())).build();
    }

    private static StreamState stream(boolean qualified) {
        return new StreamState("stream", TENANT, "checkpoint-1", StreamLifecycleState.RUNNING,
                CATALOG + ".raw.events", qualified ? "local_inventory_fixture" : "kafka", Map.of("topic", "orders"), "canal-json",
                Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, Privilege.INSERT + ",UPDATE,DELETE"),
                SESSION.getUser(), OWNER, 1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static CdcSourceInventory inventory(String provider, long end) {
        return new CdcSourceInventory(provider, "stable-local-source", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, end)));
    }

    /** Local deterministic source fixture: a compacted record gap is not a gap in the admitted interval. */
    private static final class FixtureReader implements CdcSourceReader {
        private final long start;
        private final long end;
        private final List<String> payloads;
        private final Optional<CdcSourceInventory> exact;
        private boolean sought;
        private boolean polled;

        private FixtureReader(long start, long end, List<String> payloads, Optional<CdcSourceInventory> exact) {
            this.start = start;
            this.end = end;
            this.payloads = List.copyOf(payloads);
            this.exact = exact;
        }

        @Override public List<TopicPartitionOffset> partitions() { return List.of(PARTITION); }
        @Override public Map<TopicPartitionOffset, Long> endOffsets(
                java.util.Collection<TopicPartitionOffset> partitions) {
            assertThat(partitions).containsExactly(PARTITION);
            return Map.of(PARTITION, end);
        }
        @Override public Optional<CdcSourceInventory> exactInventory() { return exact; }

        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            assertThat(offsets).containsExactlyEntriesOf(Map.of(PARTITION, start));
            sought = true;
        }
        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            assertThat(sought).isTrue();
            assertThat(polled).isFalse();
            polled = true;
            List<SourceRecord> result = new ArrayList<>();
            for (int index = 0; index < payloads.size(); index++) {
                long offset = index + 1 == payloads.size() ? end - 1 : start + index;
                result.add(new SourceRecord("orders", 0, offset, new byte[]{(byte) index},
                        payloads.get(index).getBytes(java.nio.charset.StandardCharsets.UTF_8), 1900000000000L));
            }
            return result;
        }
        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Private staging must not acknowledge the source");
        }
        @Override public void close() { }
    }
}
