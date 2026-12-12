package org.pangrova.coordinator.streaming;

import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.enums.CdcWatermarkState;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.PaimonSplitRegistry;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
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
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcTraversedPosition;
import org.pangrova.streaming.cdc.BoundCdcPageSinkWriter;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcRangeIngestor;
import org.pangrova.streaming.cdc.CdcRangeIngestResult;
import org.pangrova.streaming.cdc.CdcTaskRange;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.value.TypedRow;
import org.postgresql.ds.PGSimpleDataSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Iceberg JDBC catalog, Parquet CDC writes and PostgreSQL checkpoint recovery; source records are local fixtures. */
public class CdcCheckpointPublicationIntegrationTest extends ContainerTestBase {
    static final String CATALOG = "lake";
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

    @Test
    void firstNonzeroRetainedPositionPublishesOnlyItsExactSourceRange() throws Exception {
        verifyInitialPositionPublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyInitialPositionPublication(PGSimpleDataSource db, Path warehouse) throws Exception {
        var name = "cdc-initial-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var worker = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var sinks = new IcebergPageSinkProvider(worker);
            appendInitial(metadata, sinks);
            table.refresh();
            long base = table.currentSnapshot().snapshotId();
            var stream = stream(false).toBuilder().streamName(name).checkpointId(name).build();
            assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
            var offsets = new JdbcStreamOffsetStore(db);
            var first = offsets.freezeObservedPositions(stream, inventory(stream.sourceProvider(), 5, 7), Map.of(PARTITION,
                    new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 5, 7, 5)));
            assertThat(first).containsExactlyEntriesOf(Map.of(PARTITION, 5L));
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var anchors = new JdbcExecutionAnchorStore(db);
            var journal = new JdbcWriteCommitJournal(db);
            var staged = stage(metadata, sinks, stream, anchors, name, first.get(PARTITION), 7,
                    Optional.empty(), List.of("""
                            {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                             "data":[{"id":4,"region":"z","value":10}]}
                            """));
            assertThat(staged.intent().cdcSource().ranges()).containsExactly(
                    new CdcSourceCommitIdentity.OffsetRange(PARTITION.topic(), PARTITION.partition(), 5, 7));
            new CdcWriteCommitCoordinator(journal, intent -> publish(metadata, journal, staged, intent),
                    (source, fingerprint) -> {
                        staged.plan().requireCommittedSource(source);
                        assertThat(offsets.acknowledgeCommitted(stream, fingerprint))
                                .containsExactlyEntriesOf(Map.of(PARTITION, 7L));
                    }).commit(staged.intent());
            table.refresh();
            assertThat(read(table, base)).containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6");
            assertThat(read(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6", "4:z:10");
            assertThat(new JdbcStreamOffsetStore(db).freezeObservedPositions(stream,
                    inventory(stream.sourceProvider(), 6, 9), Map.of(PARTITION,
                        new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, 6, 9, 9))))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 7L));
        }
    }

    @Test
    void mixedSourceShapesPublishNewOptionalColumnValuesThroughRealIcebergSink() throws Exception {
        var db = (PGSimpleDataSource) MigratedPostgres.create();
        var name = "cdc-shape-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var worker = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var sinks = new IcebergPageSinkProvider(worker);
            appendInitial(metadata, sinks);
            table.updateSchema().addColumn("annotation", Types.StringType.get()).commit();
            table.refresh();
            var stream = stream(false).toBuilder().streamName(name).checkpointId(name)
                    .streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT")).build();
            assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
            var offsets = new JdbcStreamOffsetStore(db);
            offsets.freezeObservedPositions(stream, inventory(stream.sourceProvider(), 0, 2), Map.of(PARTITION,
                    new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 2, 0)));
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var staged = stage(metadata, sinks, stream, new JdbcExecutionAnchorStore(db), name, 0, 2,
                    Optional.empty(), List.of("""
                            {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                             "data":[{"id":4,"region":"z","value":10}]}
                            """, """
                            {"type":"INSERT","database":"raw","table":"events","es":1700000001000,
                             "data":[{"id":5,"region":"z","value":11,"annotation":"actual"}]}
                            """));
            assertThat(staged.ingest().commitFragments()).hasSize(1);
            commitBounded(metadata, new JdbcWriteCommitJournal(db), staged, offsets, stream, 2L);
            table.refresh();
            var values = new ArrayList<String>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    assertThat(task.deletes()).isEmpty();
                    try (var rows = records(table, task.file().path().toString(), table.schema())) {
                        for (var row : rows) {
                            values.add(row.getField("id") + ":" + row.getField("annotation"));
                        }
                    }
                }
            }
            assertThat(values).containsExactlyInAnyOrder("1:null", "2:null", "3:null", "4:null", "5:actual");
            assertThat(new JdbcStreamOffsetStore(db).loadOffsets(name)).containsExactlyEntriesOf(Map.of(PARTITION, 2L));
        }
    }

    @Test
    void persistedBatchWidthPublishesOnlyAdmittedRangesAndRecoversBeforeTheNextWidth() throws Exception {
        verifyConfiguredBatchWidth((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyConfiguredBatchWidth(PGSimpleDataSource db, Path warehouse) throws Exception {
        var name = "cdc-bounded-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var worker = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var sinks = new IcebergPageSinkProvider(worker);
            appendInitial(metadata, sinks);
            var states = new JdbcStreamStateStore(db);
            var original = stream(false).toBuilder().streamName(name).checkpointId(name)
                    .streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE",
                            "batch_size", "2")).build();
            assertThat(states.createState(original)).isTrue();
            var stream = states.loadState(name).orElseThrow();
            var offsets = new JdbcStreamOffsetStore(db);
            var observed = inventory(stream.sourceProvider(), 5, 9);
            assertThat(offsets.freezeObservedPositions(stream, observed, Map.of(PARTITION,
                    new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 5, 9, 5))))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 5L));
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var anchors = new JdbcExecutionAnchorStore(db);
            var journal = new JdbcWriteCommitJournal(db);
            var first = stageBounded(metadata, sinks, stream, anchors, "bounded-first", 5, observed, 2,
                    List.of(boundedInsert(4), boundedInsert(5), boundedInsert(6)));
            assertThat(first.intent().cdcSource().ranges()).containsExactly(
                    new CdcSourceCommitIdentity.OffsetRange("orders", 0, 5, 7));
            assertThatThrownBy(() -> new CdcWriteCommitCoordinator(journal,
                    intent -> publish(metadata, journal, first, intent), (source, fingerprint) -> {
                        throw new IllegalStateException("fixture acknowledgement unavailable");
                    }).commit(first.intent())).hasMessageContaining("fixture acknowledgement unavailable");
            assertThat(offsets.loadOffsets(name)).containsExactlyEntriesOf(Map.of(PARTITION, 5L));
            table.refresh();
            assertThat(read(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6", "4:z:4", "5:z:5");

            var next = stream.toBuilder().epoch(stream.epoch() + 1)
                    .streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE",
                            "batch_size", "1")).build();
            states.saveStateIfEpoch(next, stream.epoch());
            var changed = states.loadState(name).orElseThrow();
            var recoveredOffsets = new JdbcStreamOffsetStore(db);
            var recovered = new JdbcWriteCommitJournal(db).findCdcCheckpoint(TENANT, name, name).orElseThrow();
            assertThat(recovered.cdcSource()).isEqualTo(first.intent().cdcSource());
            assertThat(recoveredOffsets.acknowledgeCommitted(changed, recovered.commitFingerprint()))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 7L));

            // Offset 7 is invisible: the next positive connector commit advances only the admitted empty range.
            var empty = stageBounded(metadata, sinks, changed, anchors, "bounded-empty", 7, observed, 0,
                    List.of(boundedInsert(6)));
            assertThat(empty.intent().cdcSource().ranges()).containsExactly(
                    new CdcSourceCommitIdentity.OffsetRange("orders", 0, 7, 8));
            commitBounded(metadata, journal, empty, recoveredOffsets, changed, 8L);
            table.refresh();
            assertThat(read(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6", "4:z:4", "5:z:5");

            var last = stageBounded(metadata, sinks, changed, anchors, "bounded-last", 8, observed, 1,
                    List.of(boundedInsert(6)));
            assertThat(last.intent().cdcSource().ranges()).containsExactly(
                    new CdcSourceCommitIdentity.OffsetRange("orders", 0, 8, 9));
            commitBounded(metadata, journal, last, recoveredOffsets, changed, 9L);
            assertThat(recoveredOffsets.acknowledgeCommitted(changed, recovered.commitFingerprint()))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 9L));
            table.refresh();
            assertThat(read(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6", "4:z:4", "5:z:5", "6:z:6");
        }
    }

    @Test
    void boundedMultiPartitionWindowsAdvanceActualCatalogAndFullInventoryWatermark() throws Exception {
        verifyBoundedMultiPartitionWindows((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    /** Real Iceberg and checkpoint publication for six bounded windows of a three-partition local source. */
    static void verifyBoundedMultiPartitionWindows(PGSimpleDataSource db, Path warehouse) throws Exception {
        var name = "cdc-window-" + UUID.randomUUID();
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
            var stream = stream(true).toBuilder().streamName(name).checkpointId(name)
                    .streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT",
                            "batch_size", "1")).build();
            assertThat(states.createState(stream)).isTrue();
            var keys = java.util.stream.IntStream.range(0, 3)
                    .mapToObj(partition -> new TopicPartitionOffset("orders", partition)).toList();
            var initial = new CdcSourceInventory(stream.sourceProvider(), "stable-local-source",
                    keys.stream().map(key -> new CdcSourceInventory.PartitionExtent(
                            key.topic(), key.partition(), 0, 0)).toList());
            var observed = new CdcSourceInventory(stream.sourceProvider(), initial.incarnation(),
                    keys.stream().map(key -> new CdcSourceInventory.PartitionExtent(
                            key.topic(), key.partition(), 0, 2)).toList());
            Map<TopicPartitionOffset, CdcInitialPosition> positions = new java.util.HashMap<>();
            keys.forEach(key -> positions.put(key, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 0, 0)));
            var offsetStore = new JdbcStreamOffsetStore(db);
            Map<TopicPartitionOffset, Long> durable = offsetStore.freezeObservedPositions(stream, initial, positions);
            assertThat(durable).hasSize(3);
            assertThat(durable.values()).containsOnly(0L);
            var enrollment = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5), initial);
            offsetStore.enrollWatermarkPolicy(stream, enrollment);
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var anchors = new JdbcExecutionAnchorStore(db);
            var journal = new JdbcWriteCommitJournal(db);
            var source = new CdcTaskPlanner.SourceOffsets(observed);
            var firstRound = new HashSet<TopicPartitionOffset>();
            List<String> expectedRows = new ArrayList<>(List.of("1:x:4", "2:x:8", "3:x:6"));
            for (int batch = 0; batch < 6; batch++) {
                // Reopen the persisted scheduling hint before every real catalog publication.
                var priority = new JdbcStreamOffsetStore(db).partitionAdvanceOrder(stream);
                var cursor = source.startAfterOldestPending(durable, priority).orElseThrow();
                var selected = keys.get((keys.indexOf(cursor) + 1) % keys.size());
                if (batch < keys.size()) assertThat(firstRound.add(selected)).isTrue();
                long start = durable.get(selected);
                int id = 4 + batch;
                Staged staged;
                try (var reader = new FixtureReader(selected, start, start + 1, List.of(boundedInsert(id)),
                        Optional.of(observed))) {
                    staged = stageObserved(metadata, sinks, stream, anchors, name + "-" + batch, durable,
                            Optional.of(enrollment), reader, 1L, new CdcTaskPlanner.BatchWindow(1, Optional.of(cursor)));
                }
                assertThat(staged.plan().endOffsets()).containsExactlyEntriesOf(Map.of(selected, start + 1));
                assertThat(staged.intent().cdcSource().ranges()).containsExactly(
                        new CdcSourceCommitIdentity.OffsetRange(selected.topic(), selected.partition(), start, start + 1));
                assertThat(staged.intent().cdcSource().watermarkPolicy()).isPresent();
                assertThat(staged.intent().cdcSource().watermarkPolicy().orElseThrow().inventory()).isEqualTo(observed);
                Map<TopicPartitionOffset, Long> expected = new java.util.HashMap<>(durable);
                expected.put(selected, start + 1L);
                new CdcWriteCommitCoordinator(journal, intent -> publish(metadata, journal, staged, intent),
                        (src, fingerprint) -> {
                            staged.plan().requireCommittedSource(src);
                            assertThat(offsetStore.acknowledgeCommitted(stream, fingerprint)).isEqualTo(expected);
                        }).commit(staged.intent());
                durable = new JdbcStreamOffsetStore(db).loadOffsets(name);
                assertThat(durable).isEqualTo(expected);
                assertThat(staged.plan().nextStartAfter()).contains(selected);
                var watermark = offsetStore.watermarkSnapshot(stream).orElseThrow();
                if (batch < keys.size() - 1) {
                    assertThat(watermark.state()).isEqualTo(CdcWatermarkState.INITIALIZING);
                    assertThat(watermark.currentFrontier()).isEmpty();
                } else {
                    assertThat(watermark.state()).isEqualTo(CdcWatermarkState.ACTIVE);
                    assertThat(watermark.currentFrontier())
                            .contains(Instant.ofEpochMilli(1700000000000L).minusSeconds(5));
                }
                expectedRows.add(id + ":z:" + id);
            }
            assertThat(durable.values()).containsOnly(2L);
            table.refresh();
            assertThat(read(table, original)).containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6");
            assertThat(read(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrderElementsOf(expectedRows);
        }
    }

    private static Staged stageBounded(IcebergMetadata metadata, IcebergPageSinkProvider sinks, StreamState stream,
            JdbcExecutionAnchorStore anchors, String batch, long start, CdcSourceInventory observed,
            long expectedRecords, List<String> payloads) {
        try (var reader = new FixtureReader(start, 9, payloads, Optional.of(observed))) {
            return stageObserved(metadata, sinks, stream, anchors, batch, Map.of(PARTITION, start),
                    Optional.empty(), reader, expectedRecords);
        }
    }

    private static String boundedInsert(int id) {
        return """
                {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                 "data":[{"id":%d,"region":"z","value":%d}]}
                """.formatted(id, id);
    }

    private static void commitBounded(IcebergMetadata metadata, JdbcWriteCommitJournal journal, Staged staged,
            JdbcStreamOffsetStore offsets, StreamState stream, long expectedEnd) {
        new CdcWriteCommitCoordinator(journal, intent -> publish(metadata, journal, staged, intent),
                (source, fingerprint) -> {
                    staged.plan().requireCommittedSource(source);
                    assertThat(offsets.acknowledgeCommitted(stream, fingerprint))
                            .containsExactlyEntriesOf(Map.of(PARTITION, expectedEnd));
                }).commit(staged.intent());
    }

    @ParameterizedTest
    @CsvSource({"ICEBERG,INSERT,false", "ICEBERG,MERGE,false", "PAIMON,INSERT,false", "PAIMON,MERGE,false",
            "ICEBERG,INSERT,true", "PAIMON,INSERT,true"})
    void exactRangeHasAnActualConnectorPublicationAndRecoveredAck(String format, String mode, boolean visible)
            throws Exception {
        verifyRangeModePublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse, format, mode, visible);
    }

    @Test
    void unresolvedPriorPaimonSerializerVersionCannotPublishOrAcknowledgeAnEmptyRange() throws Exception {
        verifyUnsupportedPaimonVersion((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyUnsupportedPaimonVersion(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyRangeModePaimon(db, warehouse, "INSERT", false, OptionalInt.of(11));
    }

    static void verifyRangeModePublication(PGSimpleDataSource db, Path warehouse, String format, String mode,
            boolean visible) throws Exception {
        if ("ICEBERG".equals(format)) {
            var name = "cdc-invisible-" + UUID.randomUUID();
            try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
                catalog.createNamespace(Namespace.of("raw"));
                var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                        PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
                var metadata = new IcebergMetadata(catalog, CATALOG);
                var sinks = new IcebergPageSinkProvider(peer);
                appendInitial(metadata, sinks);
                table.refresh();
                long base = table.currentSnapshot().snapshotId();
                var publication = verifyRangeMode(db, metadata, new IcebergMetadata(peer, CATALOG), sinks,
                        new IcebergOutputHandleCodec(), mode, RangeFixture.inserts(visible), () -> {
                            table.refresh();
                            return table.currentSnapshot().snapshotId();
                        }, OptionalInt.empty()).orElseThrow();
                table.refresh();
                assertThat(table.currentSnapshot().summary())
                        .containsEntry("pangrova.commit.fingerprint", publication.fingerprint());
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(publication.snapshot());
                assertThat(read(table, base)).containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6");
                assertThat(read(table, publication.snapshot())).containsExactlyInAnyOrderElementsOf(expectedRows(visible));
            }
        } else if ("PAIMON".equals(format)) {
            verifyRangeModePaimon(db, warehouse, mode, visible, OptionalInt.empty());
        } else {
            throw new AssertionError("Unknown fixture format " + format);
        }
    }

    static void verifyPaimonJdbcPublication(PGSimpleDataSource db, Path warehouse, String mode, boolean visible)
            throws Exception {
        var batch = visible && "MERGE".equals(mode) ? RangeFixture.mutations() : RangeFixture.inserts(visible);
        verifyPaimonJdbcPublication(db, warehouse, mode, batch);
    }

    static void verifyPaimonJdbcOrderedUpdates(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyPaimonJdbcPublication(db, warehouse, "MERGE", RangeFixture.orderedUpdates());
    }

    private static void verifyPaimonJdbcPublication(PGSimpleDataSource db, Path warehouse, String mode,
            RangeFixture batch) throws Exception {
        var options = new org.apache.paimon.options.Options();
        options.setString("warehouse", warehouse.toUri().toString());
        options.setString("metastore", "jdbc");
        options.setString("uri", db.getURL());
        options.setString("jdbc.user", db.getUser());
        options.setString("jdbc.password", db.getPassword() == null ? "" : db.getPassword());
        verifyRangeModePaimon(db, options, warehouse, mode, batch, OptionalInt.empty());
    }

    private static void verifyRangeModePaimon(PGSimpleDataSource db, Path warehouse, String mode,
            boolean visible, OptionalInt unsupportedSdkVersion) throws Exception {
        var options = new org.apache.paimon.options.Options();
        options.setString("warehouse", warehouse.toUri().toString());
        verifyRangeModePaimon(db, options, warehouse, mode, RangeFixture.inserts(visible), unsupportedSdkVersion);
    }

    private static void verifyRangeModePaimon(PGSimpleDataSource db, org.apache.paimon.options.Options options,
            Path warehouse, String mode, RangeFixture batch, OptionalInt unsupportedSdkVersion) throws Exception {
        var context = org.apache.paimon.catalog.CatalogContext.create(options);
        try (var catalog = org.apache.paimon.catalog.CatalogFactory.createCatalog(context);
                var peer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
            catalog.createDatabase("raw", false);
            var id = org.apache.paimon.catalog.Identifier.create("raw", "events");
            var schema = org.apache.paimon.schema.Schema.newBuilder()
                    .column("id", org.apache.paimon.types.DataTypes.BIGINT())
                    .column("region", org.apache.paimon.types.DataTypes.STRING())
                    .column("value", org.apache.paimon.types.DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").build();
            catalog.createTable(id, schema, false);
            var table = (org.apache.paimon.table.FileStoreTable) catalog.getTable(id);
            var builder = table.newBatchWriteBuilder();
            try (var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.write(org.apache.paimon.data.GenericRow.of(1L,
                        org.apache.paimon.data.BinaryString.fromString("x"), 4));
                write.write(org.apache.paimon.data.GenericRow.of(2L,
                        org.apache.paimon.data.BinaryString.fromString("x"), 8));
                write.write(org.apache.paimon.data.GenericRow.of(3L,
                        org.apache.paimon.data.BinaryString.fromString("x"), 6));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var metadata = new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry());
            var reopened = new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry());
            var sinks = new PaimonPageSinkProvider(peer, warehouse.resolve("spill").toString());
            var publication = verifyRangeMode(db, metadata, reopened, sinks, new PaimonOutputHandleCodec(),
                    mode, batch, () -> currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id(),
                    unsupportedSdkVersion);
            var current = currentPaimonTable(catalog, id);
            if (unsupportedSdkVersion.isPresent()) {
                assertThat(publication).isEmpty();
            } else {
                var published = publication.orElseThrow();
                assertThat(current.snapshotManager().latestSnapshotOfUser(published.fingerprint()))
                        .hasValueSatisfying(snapshot -> assertThat(snapshot.id()).isEqualTo(published.snapshot()));
            }
            // Reopen a new SDK catalog after publication and independently read both frozen versions.
            try (var observer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
                var independent = currentPaimonTable(observer, id);
                long selected = publication.map(RangeModePublication::snapshot).orElse(original);
                assertThat(independent.latestSnapshot().orElseThrow().id()).isEqualTo(selected);
                assertThat(readPaimon(independent.copy(Map.of("scan.snapshot-id", Long.toString(original)))))
                        .containsExactlyInAnyOrderElementsOf(expectedRows(false));
                assertThat(readPaimon(independent.copy(Map.of("scan.snapshot-id", Long.toString(selected)))))
                        .containsExactlyInAnyOrderElementsOf(batch.expectedRows());
            }
        }
    }

    private static List<String> readPaimon(org.apache.paimon.table.FileStoreTable table) throws Exception {
        var read = table.newReadBuilder().withProjection(new int[]{0, 1, 2});
        var rows = new ArrayList<String>();
        try (var iterator = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                var row = iterator.next();
                rows.add(row.getLong(0) + ":" + row.getString(1) + ":" + row.getInt(2));
            }
        }
        return rows;
    }

    static org.apache.paimon.table.FileStoreTable currentPaimonTable(
            org.apache.paimon.catalog.Catalog catalog, org.apache.paimon.catalog.Identifier id) {
        try {
            return (org.apache.paimon.table.FileStoreTable) catalog.getTable(id);
        } catch (org.apache.paimon.catalog.Catalog.TableNotExistException failure) {
            throw new AssertionError("Fixture Paimon table disappeared", failure);
        }
    }

    private static List<String> expectedRows(boolean visible) {
        return visible ? List.of("1:x:4", "2:x:8", "3:x:6", "4:z:10")
                : List.of("1:x:4", "2:x:8", "3:x:6");
    }

    record RangeFixture(List<String> payloads, List<String> expectedRows,
            long envelopeCount, Optional<Instant> earliest, Optional<Instant> latest, int recordsPerPoll,
            String sourceFormat) {
        RangeFixture(List<String> payloads, List<String> expectedRows, long envelopeCount,
                Optional<Instant> earliest, Optional<Instant> latest, int recordsPerPoll) {
            this(payloads, expectedRows, envelopeCount, earliest, latest, recordsPerPoll, "canal-json");
        }

        RangeFixture(List<String> payloads, List<String> expectedRows, long envelopeCount,
                Optional<Instant> earliest, Optional<Instant> latest) {
            this(payloads, expectedRows, envelopeCount, earliest, latest, Integer.MAX_VALUE);
        }

        private static RangeFixture orderedUpdates() {
            return new RangeFixture(List.of("""
                    {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                     "data":[{"id":2,"region":"m","value":7}],"old":[{"region":"x","value":8}]}
                    """, """
                    {"type":"UPDATE","database":"raw","table":"events","es":1700000001000,
                     "data":[{"id":2,"region":"q","value":9}],"old":[{"region":"m","value":7}]}
                    """), List.of("1:x:4", "2:q:9", "3:x:6"), 2,
                    Optional.of(Instant.ofEpochMilli(1700000000000L)),
                    Optional.of(Instant.ofEpochMilli(1700000001000L)), 1);
        }

        private static RangeFixture inserts(boolean visible) {
            var time = visible ? Optional.of(Instant.ofEpochMilli(1700000000000L)) : Optional.<Instant>empty();
            return new RangeFixture(visible ? List.of("""
                    {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                     "data":[{"id":4,"region":"z","value":10}]}
                    """) : List.of(), CdcCheckpointPublicationIntegrationTest.expectedRows(visible),
                    visible ? 1 : 0, time, time);
        }

        private static RangeFixture mutations() {
            return new RangeFixture(List.of("""
                    {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                     "data":[{"id":2,"region":"q","value":9}],"old":[{"region":"x","value":8}]}
                    """, """
                    {"type":"DELETE","database":"raw","table":"events","es":1700000001000,
                     "data":[{"id":3,"region":"x","value":6}]}
                    """, """
                    {"type":"INSERT","database":"raw","table":"events","es":1700000002000,
                     "data":[{"id":4,"region":"z","value":10}]}
                    """), List.of("1:x:4", "2:q:9", "4:z:10"), 3,
                    Optional.of(Instant.ofEpochMilli(1700000000000L)),
                    Optional.of(Instant.ofEpochMilli(1700000002000L)));
        }
    }

    record RangeModePublication(String fingerprint, long snapshot) {}

    /** The durable publication fixture supports both local traversal and the exact real source SPI. */
    static Optional<RangeModePublication> verifyRangeMode(PGSimpleDataSource db,
            ConnectorMetadata metadata, ConnectorMetadata reopened, ConnectorPageSinkProvider sinks,
            ConnectorOutputHandleCodec codec, String mode, RangeFixture batch, java.util.function.LongSupplier snapshot,
            OptionalInt unsupportedSdkVersion) throws IOException {
        return verifyRangeMode(db, metadata, reopened, sinks, codec, mode, batch, snapshot,
                unsupportedSdkVersion, Optional.empty());
    }

    static Optional<RangeModePublication> verifyRangeMode(PGSimpleDataSource db,
            ConnectorMetadata metadata, ConnectorMetadata reopened, ConnectorPageSinkProvider sinks,
            ConnectorOutputHandleCodec codec, String mode, RangeFixture batch, java.util.function.LongSupplier snapshot,
            OptionalInt unsupportedSdkVersion, Optional<KafkaPublicationSource> broker) throws IOException {
        var name = "cdc-invisible-" + UUID.randomUUID();
        var builder = stream(false).toBuilder().streamName(name).checkpointId(name).sourceFormat(batch.sourceFormat())
                .streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY,
                        "INSERT".equals(mode) ? "INSERT" : "INSERT,UPDATE,DELETE"));
        broker.ifPresent(source -> builder.sourceProperties(source.properties()));
        var stream = builder.build();
        try (CdcSourceReader reader = broker.isPresent()
                ? CdcSourceRegistry.discover(CdcCheckpointPublicationIntegrationTest.class.getClassLoader()).open(stream)
                : new FixtureReader(PARTITION, 5, 8, batch.payloads(),
                        Optional.of(inventory(stream.sourceProvider(), 5, 8)), batch.recordsPerPoll())) {
            return verifyOpenedRange(db, metadata, reopened, sinks, codec, mode, batch, snapshot,
                    unsupportedSdkVersion, new OpenedRangeSource(stream, reader, broker.isPresent()));
        }
    }

    private record OpenedRangeSource(StreamState stream, CdcSourceReader reader, boolean realKafka) {}

    private static Optional<RangeModePublication> verifyOpenedRange(PGSimpleDataSource db,
            ConnectorMetadata metadata, ConnectorMetadata reopened, ConnectorPageSinkProvider sinks,
            ConnectorOutputHandleCodec codec, String mode, RangeFixture batch, java.util.function.LongSupplier snapshot,
            OptionalInt unsupportedSdkVersion, OpenedRangeSource opened) throws IOException {
        var stream = opened.stream();
        var reader = opened.reader();
        boolean realKafka = opened.realKafka();
        var name = stream.streamName();
        var states = new JdbcStreamStateStore(db);
        assertThat(states.createState(stream)).isTrue();
        var offsets = new JdbcStreamOffsetStore(db);
        var observed = reader.exactInventory().orElseThrow();
        var initial = realKafka ? reader.initialPositions(reader.partitions()) : Map.of(PARTITION,
                new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 5, 8, 5));
        var starts = offsets.freezeObservedPositions(stream, observed, initial);
        assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                .isPresent();
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquire(name, OWNER, UUID.randomUUID().toString(),
                Duration.ofMinutes(15)).orElseThrow();
        var handle = metadata.getTableHandle(SESSION, TABLE);
        var tableMetadata = metadata.getTableMetadata(SESSION, handle);
        var definitions = GeneratedColumnMetadataCodec.decode(tableMetadata.properties());
        var declaration = WriteDeclarationSnapshot.capture(TARGET, tableMetadata, definitions.toByteArray(), false);
        var permissions = CdcWriteAuthority.privileges(stream).stream().map(operation ->
                new DeferredAuthorizationScope.TablePermission(TARGET, Set.of(), operation, AuthorizedReadMode.NONE,
                        DeferredAuthorizationScope.PolicySnapshot.empty())).toList();
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var output = "INSERT".equals(mode) ? metadata.beginInsert(SESSION, handle)
                : metadata.beginCdcMerge(SESSION, handle);
        byte[] payload = codec.serialize(output);
        var binding = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(payload))
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                        .addAllWriteColumnNames(codec.writeColumnNames(output)))).build();
        var writePlan = new CdcWriteAuthority.CdcWritePlan(output, binding, receipt,
                new WriteAllocationIntent(mode, Map.of()));
        long base = output.writeBaseSnapshotId().orElseThrow();
        var plan = CdcTaskPlanner.plan(stream, CdcTaskPlanner.SourceOffsets.observe(reader), writePlan, starts,
                100L, 100L, 1, attempt(anchor),
                SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(SESSION.getUser()).build(),
                StageResourceGrant.newBuilder().setGrantId("cdc-empty-grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).build(), System.currentTimeMillis() + 60_000L,
                output.tableIdentity().orElseThrow().formatTableUuid(), base);
        var ranges = plan.tasks().stream().flatMap(task -> task.getCdcIngest().getRangesList().stream()).map(range ->
                new CdcTaskRange(range.getTopic(), range.getPartition(), range.getStartOffset(), range.getEndOffset()))
                .toList();
        if (realKafka) {
            assertThat(plan.tasks()).hasSize(2);
            assertThat(ranges).hasSize(2);
            assertThat(observed.partitions()).hasSize(2);
        }
        var ingested = ingestPlannedRanges(plan, opened, sinks, codec);
        if (batch.recordsPerPoll() == 1 && reader instanceof FixtureReader fixture) {
            assertThat(output.requiresSingleCdcRange()).isTrue();
            assertThat(codec.deserialize(codec.codecVersion(), payload).requiresSingleCdcRange()).isTrue();
            assertThat(plan.tasks()).hasSize(1);
            assertThat(ranges).hasSize(1);
            assertThat(fixture.polls).isEqualTo(batch.payloads().size());
        }
        assertThat(ingested.consumedRecordCount()).isEqualTo(batch.payloads().size());
        assertThat(ingested.decodedEnvelopeCount()).isEqualTo(batch.envelopeCount());
        assertThat(ingested.commitFragments()).hasSize(plan.tasks().size())
                .allSatisfy(fragment -> assertThat(fragment).isNotEmpty());
        assertThat(ingested.eventTimeEvidence().ranges()).hasSize(ranges.size()).allSatisfy(evidence -> {
            assertThat(evidence.earliest()).isEqualTo(batch.earliest());
            assertThat(evidence.latest()).isEqualTo(batch.latest());
        });
        var fragments = unsupportedSdkVersion.isPresent()
                ? PaimonCdcSerializerFixture.priorEmptyFragments(ingested.commitFragments(), unsupportedSdkVersion.getAsInt())
                : ingested.commitFragments();
        var intent = CdcWriteIntentFactory.create(anchor.executionId(), stream, SESSION, writePlan,
                plan.sourceWithEventTime(stream, ingested.eventTimeEvidence().ranges(), Optional.empty(),
                        reader.exactInventory().orElseThrow()),
                fragments, base, System.currentTimeMillis(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
        var journal = new JdbcWriteCommitJournal(db);
        if (unsupportedSdkVersion.isPresent()) {
            PaimonCdcSerializerFixture.assertHeld(journal, offsets, stream, intent, SESSION, output,
                    List.of(metadata, reopened), snapshot, unsupportedSdkVersion.getAsInt());
            return Optional.empty();
        }
        assertThatThrownBy(() -> new CdcWriteCommitCoordinator(journal,
                durable -> {
                    var publication = metadata.requiresPublicationClaim()
                            ? journal.publicationContext(durable, anchor.fencingToken()) : durable.commitContext();
                    metadata.finishDistributedWrite(SESSION, output, durable.fragments(), publication);
                },
                (source, fingerprint) -> { throw new IllegalStateException("fixture lost acknowledgement"); })
                .commit(intent)).hasMessageContaining("fixture lost acknowledgement");
        long published = snapshot.getAsLong();
        assertThat(published).isNotEqualTo(base);
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(starts);
        assertThat(journal.isCommitted(intent.queryId())).isTrue();
        // The actual connector must recognize the same marker after an independent catalog reopen.
        reopened.finishDistributedWrite(SESSION, output, intent.fragments(), intent.commitContext());
        assertThat(snapshot.getAsLong()).isEqualTo(published);
        journal.acknowledgeNoDeferredWork(intent.commitFingerprint());
        journal.purge(intent.queryId());
        var replacement = stream.withReacquisition("replacement-maintenance-owner");
        states.saveStateIfEpoch(replacement, stream.epoch());
        var checkpoint = new JdbcWriteCommitJournal(db).findCdcCheckpoint(
                TENANT, stream.streamName(), stream.checkpointId()).orElseThrow();
        assertThat(checkpoint.commitFingerprint()).isEqualTo(intent.commitFingerprint());
        assertThat(checkpoint.cdcSource()).isEqualTo(intent.cdcSource());
        assertThat(checkpoint.cdcSource().ranges()).containsExactlyInAnyOrderElementsOf(ranges.stream().map(range ->
                new CdcSourceCommitIdentity.OffsetRange(range.topic(), range.partition(), range.startOffset(),
                        range.endOffset())).toList());
        assertThat(new JdbcWriteCommitJournal(db).getReceipt(intent.queryId()).orElseThrow().cdcSource())
                .isEqualTo(intent.cdcSource());
        Map<TopicPartitionOffset, Long> expectedEnds = new HashMap<>();
        ranges.forEach(range -> expectedEnds.put(new TopicPartitionOffset(range.topic(), range.partition()),
                range.endOffset()));
        assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, checkpoint.commitFingerprint()))
                .isEqualTo(expectedEnds);
        assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, checkpoint.commitFingerprint()))
                .isEqualTo(expectedEnds);
        assertThat(snapshot.getAsLong()).isEqualTo(published);
        return Optional.of(new RangeModePublication(intent.commitFingerprint(), published));
    }

    private static CdcRangeIngestResult ingestPlannedRanges(CdcTaskPlanner.CdcTaskPlan plan,
            OpenedRangeSource source, ConnectorPageSinkProvider sinks, ConnectorOutputHandleCodec codec) {
        var stream = source.stream();
        var physical = plan.sourceIdentity(stream).physicalSource().orElseThrow();
        List<byte[]> fragments = new ArrayList<>();
        List<CdcCommitEventTimeEvidence.RangeEvidence> evidence = new ArrayList<>();
        long consumed = 0;
        long decoded = 0;
        for (var task : plan.tasks()) {
            var binding = task.getCdcIngest();
            var taskRanges = binding.getRangesList().stream().map(range ->
                    new CdcTaskRange(range.getTopic(), range.getPartition(), range.getStartOffset(),
                            range.getEndOffset())).toList();
            var handle = binding.getWrite().getConnector().getOutputHandle();
            CdcSourceReader workerReader = source.realKafka()
                    ? CdcSourceRegistry.discover(CdcCheckpointPublicationIntegrationTest.class.getClassLoader())
                            .open(stream)
                    : source.reader();
            CdcRangeIngestResult actual;
            try {
                actual = new CdcRangeIngestor(new CdcRangeIngestSpec(stream.streamName(), stream.checkpointId(),
                        physical, taskRanges, 10, Duration.ofMillis(source.realKafka() ? 250 : 1),
                        Duration.ofSeconds(source.realKafka() ? 30 : 5)), workerReader,
                        org.pangrova.streaming.cdc.CdcRecordConverterRegistry.discover(
                                CdcCheckpointPublicationIntegrationTest.class.getClassLoader()).get(stream.sourceFormat()),
                        new BoundCdcPageSinkWriter(sinks, SESSION,
                                codec.deserialize(handle.getCodecVersion(), handle.getPayload().toByteArray())),
                        () -> false).ingest();
            } finally {
                if (source.realKafka()) {
                    workerReader.close();
                }
            }
            assertThat(actual.observedPhysicalSource()).isEqualTo(physical);
            fragments.addAll(actual.commitFragments());
            evidence.addAll(actual.eventTimeEvidence().ranges());
            consumed = Math.addExact(consumed, actual.consumedRecordCount());
            decoded = Math.addExact(decoded, actual.decodedEnvelopeCount());
        }
        return new CdcRangeIngestResult(consumed, decoded, fragments,
                new CdcCommitEventTimeEvidence(stream.sourceFormat(), evidence), physical);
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
            assertThat(offsetStore.freezeObservedPositions(stream, inventory(stream.sourceProvider(), 0),
                    Map.of(PARTITION, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 0, 0))))
                    .containsExactlyEntriesOf(Map.of(PARTITION, 0L));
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
            assertThat(first.ingest().eventTimeEvidence().ranges()).singleElement().satisfies(evidence -> {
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
            assertThat(offsetStore.loadOffsets(stream.streamName())).containsExactlyEntriesOf(Map.of(PARTITION, 0L));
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
            assertThat(offsetStore.loadOffsets(stream.streamName())).containsExactlyEntriesOf(Map.of(PARTITION, 0L));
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
            assertThat(offsetStore.loadOffsets(stream.streamName())).containsExactlyEntriesOf(Map.of(PARTITION, 0L));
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
            assertThat(second.ingest().eventTimeEvidence().ranges()).singleElement().satisfies(evidence -> {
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
                assertThat(status.state()).isEqualTo(CdcWatermarkState.BLOCKED_UNKNOWN);
                assertThat(status.currentFrontier()).isEmpty();
                assertThat(status.historicalFrontier()).contains(Instant.ofEpochMilli(1700000001000L).minusSeconds(5));
            }
            table.refresh();
            assertThat(read(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrder("4:y:5", "2:q:9", "3:z:9", "5:z:10");
            assertThat(read(table, published)).containsExactlyInAnyOrder("4:y:5", "2:q:9");
        }
    }

    /** Shared test-jar oracle: an actual broker and official catalog, not a synthetic source reader. */
    public static void verifyRealKafkaPublication(PGSimpleDataSource db, Path warehouse, String bootstrap,
            String topic) throws Exception {
        String name = "cdc-real-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var worker = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var sinks = new IcebergPageSinkProvider(worker);
            appendInitial(metadata, sinks);
            table.refresh();
            long base = table.currentSnapshot().snapshotId();
            var state = stream(false).toBuilder().streamName(name).checkpointId(name)
                    .sourceProperties(Map.of("bootstrap.servers", bootstrap, "topic", topic,
                            "auto.offset.reset", "earliest")).build();
            var states = new JdbcStreamStateStore(db);
            assertThat(states.createState(state)).isTrue();
            var offsets = new JdbcStreamOffsetStore(db);
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var anchors = new JdbcExecutionAnchorStore(db);
            var factory = new org.pangrova.streaming.source.kafka.KafkaCdcSourceFactory();
            var partition = new TopicPartitionOffset(topic, 0);
            try (var reader = factory.open(state.checkpointId(), state.sourceProperties())) {
                var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
                assertThat(observed.endOffsets()).containsExactlyEntriesOf(Map.of(partition, 2L));
                var initial = reader.initialPositions(List.of(partition));
                var refreshed = CdcTaskPlanner.SourceOffsets.observe(reader);
                assertThat(observed.sameMembership(refreshed)).isTrue();
                var positions = offsets.freezeObservedPositions(state, refreshed.inventory(), initial);
                assertThat(positions).containsExactlyEntriesOf(Map.of(partition, 0L));
                var staged = stageObserved(metadata, sinks, state, anchors, name, positions, Optional.empty(),
                        reader, 2L);
                assertThat(staged.intent().cdcSource().physicalSource()).contains(refreshed.inventory().physicalSource());
                assertThat(staged.intent().cdcSource().ranges()).containsExactly(
                        new CdcSourceCommitIdentity.OffsetRange(topic, 0, 0, 2));
                assertThatThrownBy(() -> new CdcWriteCommitCoordinator(journal,
                        intent -> publish(metadata, journal, staged, intent),
                        (source, fingerprint) -> { throw new IllegalStateException("fixture lost acknowledgement"); })
                        .commit(staged.intent())).hasMessageContaining("fixture lost acknowledgement");
                assertThat(offsets.loadOffsets(state.streamName())).isEqualTo(positions);
                table.refresh();
                long published = table.currentSnapshot().snapshotId();
                assertThat(published).isNotEqualTo(base);
                assertThat(read(table, base)).containsExactlyInAnyOrder("1:x:4", "2:x:8", "3:x:6");
                assertThat(read(table, published)).containsExactlyInAnyOrder("1:x:4", "2:q:9", "3:x:6", "4:z:10");
                journal.acknowledgeNoDeferredWork(staged.intent().commitFingerprint());
                journal.purge(staged.intent().queryId());
                var replacement = state.withReacquisition("replacement-real-kafka-owner");
                states.saveStateIfEpoch(replacement, state.epoch());
                var recovered = new JdbcWriteCommitJournal(db).findCdcCheckpoint(TENANT, state.streamName(),
                        state.checkpointId()).orElseThrow();
                assertThat(recovered.commitFingerprint()).isEqualTo(staged.intent().commitFingerprint());
                assertThat(recovered.cdcSource()).isEqualTo(staged.intent().cdcSource());
                assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(replacement, recovered.commitFingerprint()))
                        .containsExactlyEntriesOf(Map.of(partition, 2L));
                assertThat(reader.exactInventory().orElseThrow().physicalSource())
                        .isEqualTo(recovered.cdcSource().physicalSource().orElseThrow());
                table.refresh();
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
            }
        }
    }

    static JdbcCatalog openCatalog(PGSimpleDataSource db, Path warehouse, String name) {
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
        try (var reader = new FixtureReader(start, end, payloads, Optional.of(
                inventory(stream.sourceProvider(), enrollment.isPresent() ? 0 : start, end)))) {
            return stageObserved(metadata, sinks, stream, anchors, batch, Map.of(PARTITION, start),
                    enrollment, reader, payloads.size());
        }
    }

    private static Staged stageObserved(IcebergMetadata metadata, IcebergPageSinkProvider sinks, StreamState stream,
            JdbcExecutionAnchorStore anchors, String batch, Map<TopicPartitionOffset, Long> starts,
            Optional<CdcWatermarkPolicy> enrollment, CdcSourceReader reader, long expectedRecords) {
        return stageObserved(metadata, sinks, stream, anchors, batch, starts, enrollment, reader, expectedRecords,
                CdcTaskPlanner.BatchWindow.startingAfter(Optional.empty()));
    }

    private static Staged stageObserved(IcebergMetadata metadata, IcebergPageSinkProvider sinks, StreamState stream,
            JdbcExecutionAnchorStore anchors, String batch, Map<TopicPartitionOffset, Long> starts,
            Optional<CdcWatermarkPolicy> enrollment, CdcSourceReader reader, long expectedRecords,
            CdcTaskPlanner.BatchWindow window) {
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
        boolean appendOnly = CdcWriteAuthority.privileges(stream).equals(Set.of(Privilege.INSERT));
        var output = (IcebergOutputTableHandle) (appendOnly
                ? metadata.beginInsert(SESSION, handle) : metadata.beginCdcMerge(SESSION, handle));
        var writePlan = new CdcWriteAuthority.CdcWritePlan(output, outputWire(output), receipt,
                new WriteAllocationIntent(appendOnly ? "INSERT" : "MERGE", Map.of()));
        var plan = CdcTaskPlanner.plan(stream, CdcTaskPlanner.SourceOffsets.observe(reader),
                writePlan, starts, 100L, 100L, 1, window, attempt(anchor),
                SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(SESSION.getUser()).build(),
                StageResourceGrant.newBuilder().setGrantId("cdc-grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).build(), System.currentTimeMillis() + 60_000L,
                output.tableUuid(), output.baseSnapshotId());
        assertThat(plan.tasks()).hasSize(1);
        var ranges = plan.tasks().get(0).getCdcIngest().getRangesList().stream().map(range ->
                new CdcTaskRange(range.getTopic(), range.getPartition(), range.getStartOffset(), range.getEndOffset())).toList();
        var spec = new CdcRangeIngestSpec(stream.streamName(), stream.checkpointId(),
                plan.sourceIdentity(stream).physicalSource().orElseThrow(), ranges,
                10, Duration.ofMillis(250), Duration.ofSeconds(20));
        var workerOutput = new IcebergOutputHandleCodec();
        var actualOutput = workerOutput.deserialize(workerOutput.codecVersion(), workerOutput.serialize(output));
        var actual = new CdcRangeIngestor(spec, reader,
                org.pangrova.streaming.cdc.CdcRecordConverterRegistry.discover(
                        CdcCheckpointPublicationIntegrationTest.class.getClassLoader()).get(stream.sourceFormat()),
                new BoundCdcPageSinkWriter(sinks, SESSION, actualOutput), () -> false).ingest();
        assertThat(actual.consumedRecordCount()).isEqualTo(expectedRecords);
        var intent = CdcWriteIntentFactory.create(anchor.executionId(), stream, SESSION, writePlan,
                plan.sourceWithEventTime(stream, actual.eventTimeEvidence().ranges(), enrollment, reader.exactInventory().orElseThrow()),
                actual.commitFragments(), output.baseSnapshotId(), System.currentTimeMillis(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken());
        return new Staged(plan, output, intent, actual);
    }

    private static WriteCommitEntry withoutEventTime(WriteCommitEntry original) {
        var source = original.cdcSource();
        var unknown = new CdcSourceCommitIdentity(source.streamId(), source.sourceEpoch(), source.ranges(),
                Optional.empty(), Optional.empty(), source.physicalSource());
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
        return inventory(provider, 0, end);
    }

    private static CdcSourceInventory inventory(String provider, long begin, long end) {
        return new CdcSourceInventory(provider, "stable-local-source", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, begin, end)));
    }

    /** Local deterministic source fixture: a compacted record gap is not a gap in the admitted interval. */
    private static final class FixtureReader implements CdcSourceReader {
        private final TopicPartitionOffset partition;
        private final long start;
        private final long end;
        private final List<String> payloads;
        private final Optional<CdcSourceInventory> exact;
        private final int recordsPerPoll;
        private boolean sought;
        private int polls;
        private int nextRecord;

        private FixtureReader(long start, long end, List<String> payloads, Optional<CdcSourceInventory> exact) {
            this(PARTITION, start, end, payloads, exact);
        }

        private FixtureReader(TopicPartitionOffset partition, long start, long end, List<String> payloads,
                Optional<CdcSourceInventory> exact) {
            this(partition, start, end, payloads, exact, Integer.MAX_VALUE);
        }

        private FixtureReader(TopicPartitionOffset partition, long start, long end, List<String> payloads,
                Optional<CdcSourceInventory> exact, int recordsPerPoll) {
            this.partition = partition;
            this.start = start;
            this.end = end;
            this.payloads = List.copyOf(payloads);
            this.exact = exact;
            this.recordsPerPoll = recordsPerPoll;
        }

        @Override public List<TopicPartitionOffset> partitions() {
            return exact.map(inventory -> inventory.partitions().stream()
                    .map(extent -> new TopicPartitionOffset(extent.topic(), extent.partition())).toList())
                    .orElse(List.of(partition));
        }
        @Override public Map<TopicPartitionOffset, Long> endOffsets(
                java.util.Collection<TopicPartitionOffset> partitions) {
            var ends = exact.map(inventory -> new CdcTaskPlanner.SourceOffsets(inventory).endOffsets())
                    .orElse(Map.of(partition, end));
            Map<TopicPartitionOffset, Long> result = new java.util.HashMap<>();
            partitions.forEach(key -> result.put(key, java.util.Objects.requireNonNull(ends.get(key))));
            return Map.copyOf(result);
        }
        @Override public Optional<CdcSourceInventory> exactInventory() { return exact; }

        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            assertThat(offsets).containsExactlyEntriesOf(Map.of(partition, start));
            sought = true;
        }
        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            assertThat(sought).isTrue();
            assertThat(polls == 0 || nextRecord < payloads.size()).isTrue();
            polls++;
            List<SourceRecord> result = new ArrayList<>();
            int count = Math.min(Math.min(recordsPerPoll, maxRecords), payloads.size() - nextRecord);
            for (int remaining = count; remaining > 0; remaining--) {
                int index = nextRecord++;
                long offset = index + 1 == payloads.size() ? end - 1 : start + index;
                result.add(new SourceRecord(partition.topic(), partition.partition(), offset, new byte[]{(byte) index},
                        payloads.get(index).getBytes(java.nio.charset.StandardCharsets.UTF_8), 1900000000000L));
            }
            return result;
        }
        @Override public Map<TopicPartitionOffset, CdcTraversedPosition> traversedPositions(
                java.util.Collection<TopicPartitionOffset> partitions) {
            if (!payloads.isEmpty()) {
                return Map.of();
            }
            assertThat(polls).isPositive();
            assertThat(partitions).containsExactly(partition);
            return Map.of(partition, new CdcTraversedPosition(start, end, start, end));
        }
        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Private staging must not acknowledge the source");
        }
        @Override public void close() { }
    }
}
