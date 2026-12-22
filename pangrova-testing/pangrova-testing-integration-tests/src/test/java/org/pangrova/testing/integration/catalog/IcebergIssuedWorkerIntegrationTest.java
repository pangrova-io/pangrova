package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.iceberg.IcebergWriteCandidate;
import org.pangrova.connector.iceberg.IcebergIssuedPageSink;
import org.pangrova.connector.iceberg.IcebergReservedFileIO;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.integration.e2e.write.IssuedSdkWorkerTestDriver;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.value.TypedRow;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK Worker Parquet PageSink -> existing durable V156 issuance -> elected journal -> V196/V192 -> V194. */
public class IcebergIssuedWorkerIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "docs");
    static final String WORKER = "fixture-worker";
    private static final String WORKER_DOMAIN = UUID.randomUUID().toString();
    private static final String WORKER_INCARNATION = UUID.randomUUID().toString();

    @TempDir Path directory;

    @Test
    void issuedWorkerS3() throws Exception {
        fixture(StorageType.S3);
    }

    @Test
    void issuedWorkerOss() throws Exception {
        fixture(StorageType.OSS);
    }

    @Test
    @Timeout(90)
    void issuedWorkerOssWire() throws Exception {
        OssSdkWireFixture.exercise(directory, "iceberg-issued", fixture -> {
            exercise(MigratedPostgres.create(), StorageType.OSS, fixture.wire().endpoint(),
                    fixture::provider, Files.createDirectory(directory.resolve("spool")),
                    fixture.wire()::omitPutVersion);
            assertThat(fixture.wire().requests().stream().filter(req -> "PUT".equals(req.method()))).hasSize(7);
            assertThat(fixture.wire().requests()).noneMatch(req -> "DELETE".equals(req.method()));
        });
    }

    @Test
    @Timeout(120)
    void issuedWorkerWholeOverwriteOssWire() throws Exception {
        exerciseOfficialOssOverwrite(MigratedPostgres.create(), directory);
    }

    public static void exerciseOfficialOssOverwrite(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exercise(directory, "issued-overwrite", fixture -> {
            exerciseOverwrite(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                    Files.createDirectory(directory.resolve("spool")), fixture.wire()::omitPutVersion);
            var puts = fixture.wire().requests().stream().filter(req -> "PUT".equals(req.method())).toList();
            assertThat(puts.stream().filter(req -> req.path().contains("/data/attempt-")))
                    .hasSize(5).extracting(req -> req.path()).doesNotHaveDuplicates();
            assertThat(puts.stream().filter(req -> req.path().endsWith(".metadata.json"))).hasSize(3);
            assertThat(fixture.wire().requests()).noneMatch(req -> "DELETE".equals(req.method()));
        });
    }

    @Test
    void issuedWorkerWholeOverwriteFileBackedS3() throws Exception {
        exerciseFileBackedOverwrite(MigratedPostgres.create(), directory);
    }

    public static void exerciseFileBackedOverwrite(DataSource db, Path directory) throws Exception {
        var store = new PaimonSdkObjectStoreFixture(StorageType.S3, Files.createDirectory(directory.resolve("objects")));
        exerciseOverwrite(db, StorageType.S3, "https://storage.example.invalid", store::provider,
                Files.createDirectory(directory.resolve("spool")), null);
    }

    private void fixture(StorageType provider) throws Exception {
        var store = new PaimonSdkObjectStoreFixture(provider, Files.createDirectory(directory.resolve("objects")));
        exercise(MigratedPostgres.create(), provider, "https://storage.example.invalid", store::provider,
                Files.createDirectory(directory.resolve("spool")));
        assertThat(store.puts()).isEqualTo(6);
    }

    @Test
    @Timeout(120)
    void originalOfficialS3WorkerRole() throws Exception {
        exerciseOriginalOfficialS3(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalOfficialS3(DataSource db, Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                exerciseOriginalRole(db, StorageType.S3, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool"))));
    }

    @Test
    @Timeout(120)
    void originalOfficialOssWorkerRole() throws Exception {
        exerciseOriginalOfficialOss(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalOfficialOss(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "original-iceberg-role", fixture ->
                exerciseOriginalRole(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool"))));
    }

    @Test
    @Timeout(180)
    void recoversCommittedS3DataAndDeleteAdoptionWithoutRepeatingWrites() throws Exception {
        var loss = new IcebergAcknowledgementLoss();
        exerciseOriginalCdcS3(loss.wrap(MigratedPostgres.create()), directory);
        loss.requireRecovered(false);
    }

    @Test
    @Timeout(180)
    void recoversCommittedOssDataAndDeleteAdoptionWithoutRepeatingWrites() throws Exception {
        var loss = new IcebergAcknowledgementLoss();
        exerciseOriginalCdcOss(loss.wrap(MigratedPostgres.create()), directory);
        loss.requireRecovered(false);
    }

    @Test
    @Timeout(180)
    void refusesUncommittedWorkerPairWithoutReinsertingEitherSlot() throws Exception {
        var db = MigratedPostgres.create();
        var loss = new IcebergAcknowledgementLoss(true);
        assertThatThrownBy(() -> exerciseOriginalCdcS3(loss.wrap(db), directory))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Original Worker adoption is missing from the committed batch");
        loss.requirePairAbsent(db);
    }

    @Test
    @Timeout(180)
    void recoversCommittedS3ObjectAcknowledgementsThroughPartialDeleteCompaction() throws Exception {
        var loss = new IcebergAcknowledgementLoss();
        exerciseAcceptedPartialCdcDeleteThenCompaction(loss.wrap(MigratedPostgres.create()), directory, StorageType.S3);
        loss.requireRecovered(true);
    }

    @Test
    @Timeout(180)
    void recoversCommittedOssObjectAcknowledgementsThroughPartialDeleteCompaction() throws Exception {
        var loss = new IcebergAcknowledgementLoss();
        exerciseAcceptedPartialCdcDeleteThenCompaction(loss.wrap(MigratedPostgres.create()), directory, StorageType.OSS);
        loss.requireRecovered(true);
    }

    @Test
    @Timeout(120)
    void originalCdcOfficialS3WorkerRole() throws Exception {
        exerciseOriginalCdcS3(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalCdcS3(DataSource db, Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                exerciseOriginalCdcRole(db, StorageType.S3, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), CdcCase.UPDATE));
    }

    @Test
    @Timeout(120)
    void originalCdcOfficialOssWorkerRole() throws Exception {
        exerciseOriginalCdcOss(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalCdcOss(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "original-iceberg-cdc-role", fixture ->
                exerciseOriginalCdcRole(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), CdcCase.UPDATE));
    }

    @Test
    @Timeout(120)
    void originalEmptyCdcOfficialS3WorkerRole() throws Exception {
        exerciseOriginalEmptyCdcS3(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalEmptyCdcS3(DataSource db, Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                exerciseOriginalCdcRole(db, StorageType.S3, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), CdcCase.EMPTY));
    }

    @Test
    @Timeout(120)
    void originalEmptyCdcOfficialOssWorkerRole() throws Exception {
        exerciseOriginalEmptyCdcOss(MigratedPostgres.create(), directory);
    }

    public static void exerciseOriginalEmptyCdcOss(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "original-iceberg-empty-cdc-role", fixture ->
                exerciseOriginalCdcRole(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), CdcCase.EMPTY));
    }

    @Test
    @Timeout(120)
    void originalCdcDataOnlyOfficialS3WorkerRole() throws Exception {
        exerciseOriginalCdcSingleSlotS3(MigratedPostgres.create(), directory, true);
    }

    @Test
    @Timeout(120)
    void originalCdcDeleteOnlyOfficialS3WorkerRole() throws Exception {
        exerciseOriginalCdcSingleSlotS3(MigratedPostgres.create(), directory, false);
    }

    public static void exerciseOriginalCdcSingleSlotS3(DataSource db, Path directory, boolean data) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                exerciseOriginalCdcRole(db, StorageType.S3, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), data ? CdcCase.DATA : CdcCase.DELETE));
    }

    @Test
    @Timeout(120)
    void originalCdcDataOnlyOfficialOssWorkerRole() throws Exception {
        exerciseOriginalCdcSingleSlotOss(MigratedPostgres.create(), directory, true);
    }

    @Test
    @Timeout(120)
    void originalCdcDeleteOnlyOfficialOssWorkerRole() throws Exception {
        exerciseOriginalCdcSingleSlotOss(MigratedPostgres.create(), directory, false);
    }

    public static void exerciseOriginalCdcSingleSlotOss(DataSource db, Path directory, boolean data) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "original-iceberg-single-slot-cdc-role", fixture ->
                exerciseOriginalCdcRole(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")), data ? CdcCase.DATA : CdcCase.DELETE));
    }

    @Test
    @Timeout(120)
    void originalInsertOnlyCdcS3WorkerRole() throws Exception {
        exerciseOriginalInsertOnlyCdcS3(MigratedPostgres.create(), directory, false);
    }

    @Test
    @Timeout(120)
    void originalEmptyInsertOnlyCdcS3WorkerRole() throws Exception {
        exerciseOriginalInsertOnlyCdcS3(MigratedPostgres.create(), directory, true);
    }

    public static void exerciseOriginalInsertOnlyCdcS3(DataSource db, Path directory, boolean empty) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                exerciseOriginalCdcRole(db, StorageType.S3, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")),
                        empty ? CdcCase.EMPTY_INSERT : CdcCase.INSERT_ONLY));
    }

    @Test
    @Timeout(120)
    void originalInsertOnlyCdcOssWorkerRole() throws Exception {
        exerciseOriginalInsertOnlyCdcOss(MigratedPostgres.create(), directory, false);
    }

    @Test
    @Timeout(120)
    void originalEmptyInsertOnlyCdcOssWorkerRole() throws Exception {
        exerciseOriginalInsertOnlyCdcOss(MigratedPostgres.create(), directory, true);
    }

    public static void exerciseOriginalInsertOnlyCdcOss(DataSource db, Path directory, boolean empty) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "original-iceberg-insert-cdc-role", fixture ->
                exerciseOriginalCdcRole(db, StorageType.OSS, fixture.wire().endpoint(), fixture::provider,
                        Files.createDirectory(directory.resolve("spool")),
                        empty ? CdcCase.EMPTY_INSERT : CdcCase.INSERT_ONLY));
    }

    @Test
    @Timeout(180)
    void acceptedCdcDeleteThenOriginalDeleteAwareCompaction() throws Exception {
        exerciseAcceptedCdcDeleteThenCompaction(MigratedPostgres.create(), directory);
    }

    public static void exerciseAcceptedCdcDeleteThenCompaction(DataSource db, Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> exerciseAcceptedCdcDeleteThenCompaction(
                db, StorageType.S3, wire.wire().endpoint(), wire::provider,
                IcebergRetainedCompactionWorkerFixture.WireSession.s3(wire),
                Files.createDirectory(directory.resolve("spool"))));
    }

    @Test
    @Timeout(180)
    void acceptedOssCdcDeleteThenOriginalDeleteAwareCompaction() throws Exception {
        exerciseAcceptedOssCdcDeleteThenCompaction(MigratedPostgres.create(), directory);
    }

    public static void exerciseAcceptedOssCdcDeleteThenCompaction(DataSource db, Path directory) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(directory, "iceberg-delete-aware-original-oss",
                wire -> exerciseAcceptedCdcDeleteThenCompaction(db, StorageType.OSS, wire.wire().endpoint(),
                        wire::provider, IcebergRetainedCompactionWorkerFixture.WireSession.oss(wire),
                        Files.createDirectory(directory.resolve("spool"))));
    }

    @Test
    @Timeout(180)
    void acceptedPartialCdcDeleteThenOriginalDeleteAwareCompaction() throws Exception {
        exerciseAcceptedPartialCdcDeleteThenCompaction(MigratedPostgres.create(), directory, StorageType.S3);
    }

    @Test
    @Timeout(180)
    void acceptedOssPartialCdcDeleteThenOriginalDeleteAwareCompaction() throws Exception {
        exerciseAcceptedPartialCdcDeleteThenCompaction(MigratedPostgres.create(), directory, StorageType.OSS);
    }

    public static void exerciseAcceptedPartialCdcDeleteThenCompaction(DataSource db, Path directory,
            StorageType provider) throws Exception {
        if (provider == StorageType.S3) {
            S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> exerciseAcceptedCdcDeleteThenCompaction(
                    db, provider, wire.wire().endpoint(), wire::provider,
                    IcebergRetainedCompactionWorkerFixture.WireSession.s3(wire),
                    Files.createDirectory(directory.resolve("spool")), CdcCase.PARTIAL_DELETE));
        } else {
            OssSdkWireFixture.exerciseDefaultTrust(directory, "iceberg-partial-delete-oss",
                    wire -> exerciseAcceptedCdcDeleteThenCompaction(db, provider, wire.wire().endpoint(),
                            wire::provider, IcebergRetainedCompactionWorkerFixture.WireSession.oss(wire),
                            Files.createDirectory(directory.resolve("spool")), CdcCase.PARTIAL_DELETE));
        }
    }

    private static void exerciseAcceptedCdcDeleteThenCompaction(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, IcebergRetainedCompactionWorkerFixture.WireSession wire,
            Path spool) throws Exception {
        exerciseAcceptedCdcDeleteThenCompaction(db, provider, endpoint, stores, wire, spool, CdcCase.DELETE);
    }

    private static void exerciseAcceptedCdcDeleteThenCompaction(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, IcebergRetainedCompactionWorkerFixture.WireSession wire,
            Path spool, CdcCase scenario) throws Exception {
        var accepted = exerciseOriginalCdcRole(db, provider, endpoint, stores, spool, scenario);
        var first = accepted.fixture();
        var retained = retained(db, first, accepted.publication().publishedVersion());
        org.apache.iceberg.TableMetadata current;
        try (var io = fileIo(first, stores, spool, retained.members()); var catalog = catalog(first, io)) {
            current = ((HasTableOperations) catalog.loadTable(TABLE)).operations().current();
        }
        var currentFixture = new IcebergWriteObjectAuthorityIntegrationTest.Fixture(first.owner(), first.intent(),
                current, first.location(), first.plan(), first.authority(), first.declaration());
        var compacted = IcebergRetainedCompactionPlanningFixture.verifyDeleteAware(
                db, currentFixture, retained, wire, spool, scenario.current);
        var finalVersion = retained(db, currentFixture, compacted.terminal().snapshotId());
        try (var io = fileIo(first, stores, spool, finalVersion.members()); var catalog = catalog(first, io)) {
            var table = catalog.loadTable(TABLE);
            assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);
            assertThat(table.currentSnapshot().parentId()).isEqualTo(retained.snapshot());
            assertCdcRows(table, finalVersion.snapshot(), scenario.current.toArray(Long[]::new));
            try (var tasks = table.newScan().planFiles()) {
                if (scenario.current.isEmpty()) {
                    assertThat(tasks).isEmpty();
                } else {
                    assertThat(tasks).singleElement().satisfies(task -> {
                        assertThat(task.deletes()).isEmpty();
                        assertThat(task.file().recordCount()).isEqualTo(scenario.current.size());
                    });
                }
            }
        }
        var historical = retained(db, first, first.metadata().currentSnapshot().snapshotId());
        assertRetainedCdcRows(first, stores, spool, historical, scenario.parentRows());
        assertRetainedCdcRows(first, stores, spool, retained, scenario.current.toArray(Long[]::new));
    }

    private static void assertRetainedCdcRows(IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            org.pangrova.protocol.catalog.IcebergCatalogPublication.Retained receipt, Long... expected)
            throws Exception {
        // Reopen each accepted historical cohort independently, not via the latest snapshot's admitted members.
        try (var io = fileIo(first, stores, spool, receipt.members())) {
            var table = new org.apache.iceberg.BaseTable(
                    new org.apache.iceberg.StaticTableOperations(receipt.metadataUri(), io), TABLE.toString());
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(receipt.snapshot());
            assertCdcRows(table, receipt.snapshot(), expected);
        }
    }

    private static org.pangrova.protocol.catalog.IcebergCatalogPublication.Retained retained(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, long snapshot) throws SQLException {
        var plan = first.plan();
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            var selected = org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergRetainedSnapshots.load(
                    connection, first.declaration(), plan.tenant(), plan.controlTableId(), plan.tableUuid(), snapshot);
            connection.commit();
            return selected;
        }
    }

    private record CdcAccepted(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            org.pangrova.connector.api.commit.NativeWriteFinalization publication) {}

    /** DATA-only remains a MERGE-declared stream; it does not claim the separate INSERT-only public contract. */
    private enum CdcCase {
        UPDATE(List.of("UPDATE"), 2, DataOperations.OVERWRITE, List.of(9L)),
        EMPTY(List.of("UPDATE"), 0, null, List.of(7L)),
        DATA(List.of("INSERT", "UPDATE"), 1, DataOperations.APPEND, List.of(7L, 9L)),
        DELETE(List.of("DELETE"), 1, DataOperations.DELETE, List.of()),
        PARTIAL_DELETE(List.of("DELETE"), 1, DataOperations.DELETE, List.of(9L)),
        INSERT_ONLY(List.of("INSERT"), 1, DataOperations.APPEND, List.of(7L, 9L)),
        EMPTY_INSERT(List.of("INSERT"), 0, null, List.of(7L));

        private final List<String> privileges;
        private final int slots;
        private final String operation;
        private final List<Long> current;

        CdcCase(List<String> privileges, int slots, String operation, List<Long> current) {
            this.privileges = privileges;
            this.slots = slots;
            this.operation = operation;
            this.current = current;
        }

        private Long[] parentRows() { return this == PARTIAL_DELETE ? new Long[] {7L, 9L} : new Long[] {7L}; }

        private boolean appendOnly() { return this == INSERT_ONLY || this == EMPTY_INSERT; }

        private boolean empty() { return this == EMPTY || this == EMPTY_INSERT; }

        private String writeMode() { return appendOnly() ? "INSERT" : "MERGE"; }

        private List<org.pangrova.protocol.v2.CdcWriteOperation> operations() {
            return privileges.stream().map(name -> org.pangrova.protocol.v2.CdcWriteOperation.valueOf(
                    "CDC_WRITE_OPERATION_" + name)).toList();
        }

        private List<String> expectedOutputs(org.pangrova.protocol.catalog.IcebergCdcIssuedWrite allocation) {
            return switch (this) {
                case UPDATE -> allocation.uris();
                case EMPTY, EMPTY_INSERT -> List.of();
                case DATA, INSERT_ONLY -> List.of(allocation.uri());
                case DELETE, PARTIAL_DELETE -> List.of(
                        allocation.uri(IcebergCdcSlotKind.POSITION_DELETE));
            };
        }

        private void emit(org.pangrova.connector.api.data.ConnectorPageSink sink) {
            if (appendOnly()) {
                if (!empty()) sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putLong("id", 9L).build())));
                return;
            }
            var mutation = (org.pangrova.connector.api.data.ConnectorCdcPageSink) sink;
            switch (this) {
                case UPDATE -> {
                    mutation.appendRow(TypedRow.builder().putLong("id", 7L).build(),
                            org.pangrova.connector.api.enums.CdcRowKind.UPDATE_BEFORE);
                    mutation.appendRow(TypedRow.builder().putLong("id", 9L).build(),
                            org.pangrova.connector.api.enums.CdcRowKind.UPDATE_AFTER);
                }
                case DATA -> mutation.appendRow(TypedRow.builder().putLong("id", 9L).build(),
                        org.pangrova.connector.api.enums.CdcRowKind.INSERT);
                case DELETE, PARTIAL_DELETE -> mutation.appendRow(TypedRow.builder().putLong("id", 7L).build(),
                        org.pangrova.connector.api.enums.CdcRowKind.DELETE);
                case EMPTY -> { }
                default -> throw new AssertionError("Unexpected CDC test case");
            }
        }
    }

    /** Exercise the same original task tracker, real registered TLS and immutable accepted SDK parent. */
    private static CdcAccepted exerciseOriginalCdcRole(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, CdcCase scenario) throws Exception {
        boolean empty = scenario.empty();
        var parent = appendParent(db, provider, endpoint, stores, spool, null, scenario.parentRows());
        var planned = IcebergWriteObjectAuthorityIntegrationTest.planAppend(
                db, parent.fixture(), parent.metadata(), stores);
        var meta = parent.metadata();
        var handle = new IcebergOutputTableHandle("db", "docs", meta.uuid(), meta.location(),
                org.apache.iceberg.SchemaParser.toJson(meta.schema()),
                org.apache.iceberg.PartitionSpecParser.toJson(meta.spec()), 2, meta.currentSnapshot().snapshotId(),
                scenario.writeMode(), org.pangrova.connector.iceberg.enums.IcebergOverwriteScope.NONE, Map.of(),
                org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties.capture(meta.properties()), true);
        var codec = new IcebergOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        var supplied = WriteOutputBinding.parseFrom(planned.binding());
        var serialized = supplied.getConnector().getOutputHandle().toBuilder()
                .setCodecVersion(codec.codecVersion())
                .setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(payload))
                .clearWriteColumnNames().addAllWriteColumnNames(codec.writeColumnNames(handle));
        var binding = supplied.toBuilder().setConnector(supplied.getConnector().toBuilder()
                .setOutputHandle(serialized)).build();
        var format = new org.pangrova.connector.iceberg.IcebergSdkOriginalWriteFormat();
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads(db);
        var owner = planned.owner();
        var stream = originalCdcStream(db, owner, scenario);
        var physicalSource = new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "original-cdc-source");
        var source = new org.pangrova.connector.api.commit.CdcSourceCommitIdentity(
                stream.streamName(), stream.checkpointId(),
                List.of(new org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange("events", 0, 10, 11)),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.of(physicalSource));
        var offsets = new org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore(db);
        var partition = new org.pangrova.streaming.api.checkpoint.TopicPartitionOffset("events", 0);
        String taskId = "original-cdc";
        var builder = CanonicalTaskRequestTestFixture.builder(taskId, owner.executionId(), 1, 0,
                TaskKind.TASK_KIND_CDC_INGEST, new byte[0]).clearSubstraitPlanChecksum();
        builder.setAttempt(builder.getAttempt().toBuilder().setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                .setFencingToken(owner.fencingToken())).setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(WORKER_DOMAIN).setIncarnationId(WORKER_INCARNATION)));
        builder.setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"));
        builder.setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                .setGrantId("original-cdc-grant").setCpuSlots(1)
                .setNativeMemoryBytes(64L * 1024 * 1024).setJvmHeapBytes(128L * 1024 * 1024)
                .setSpillBytes(16L * 1024 * 1024).setObjectStoreWriteBytes(16L * 1024 * 1024)
                .setObjectStoreReadBytes(32L * 1024 * 1024));
        builder.setCdcIngest(org.pangrova.protocol.v2.CdcIngestBinding.newBuilder()
                .setStreamId(stream.streamName()).setTenantId("tenant")
                .setSourceOwnershipEpoch(Long.toString(stream.epoch()))
                .setSourceProvider("kafka").setSourceIncarnation("original-cdc-source").setFormatId("debezium-json")
                .setCommitIntentId("original-cdc-range").setTargetTableUuid(meta.uuid())
                .setBaseSnapshotId(handle.baseSnapshotId())
                .setCommitIdentitySha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1}))
                .addAllAllowedOperations(scenario.operations())
                .setWrite(binding).addRanges(org.pangrova.protocol.v2.CdcSourceRange.newBuilder()
                        .setTopic("events").setPartition(0).setStartOffset(10).setEndOffset(11)));
        var request = builder.build();
        var original = format.reopenCdcWorker(request, planned.declaration());
        var physical = org.pangrova.coordinator.task.TaskPhysicalWriteInventory.projectSdk(
                request, original.allocation());
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                original.allocation().original().seal().toByteArray(), physical);
        byte[] elected;
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            taskJournal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), taskId,
                    WORKER, "SCHEDULED", 1, 0, issuance)));
            var registry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(db);
            var worker = registerOriginalWorker(registry);
            var exchange = new org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange(
                    id -> taskId.equals(id) ? org.pangrova.protocol.rest.task.SubmitTaskRequest.from(request) : null,
                    id -> WORKER, task -> format.reopenWorker(task, planned.declaration()), authority,
                    java.util.Optional.of(task -> format.reopenCdcWorker(task, planned.declaration())));
            var unrelated = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                    id -> null, new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker(), ignored -> {
                        throw new AssertionError("Original Iceberg CDC cannot borrow another format write owner");
                    });
            var session = org.pangrova.worker.connector.session.TaskConnectorSession.from(
                    request.getSecurity(), request.getAttempt(), "lake", Map.of());
            var resolved = new HashMap<>(planned.declaration().properties());
            String prefix = "native.storage." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".";
            resolved.put(prefix + "access-key", "fixture");
            resolved.put(prefix + "secret-key", "fixture");
            try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(
                        Files.createTempDirectory(spool, "original-iceberg-cdc-tls-"));
                    var control = new OrdinaryFileCustodyTestTransport(ca, registry, worker, unrelated,
                            java.util.Optional.empty(), java.util.Optional.of(exchange))) {
                var access = control.reporter().icebergOriginalReadAccess().orElseThrow();
                var selected = access.cdcParent(original);
                assertThat(selected.parent().identity().snapshot()).isEqualTo(handle.baseSnapshotId());
                var real = format.cdcWorkerResources(request, planned.declaration(), resolved, session,
                        access, spool, 16L * 1024 * 1024);
                try (var sink = scenario.appendOnly()
                        ? real.pageSinkProvider().createCdcAppendPageSink(null, session, real.handle())
                        : real.pageSinkProvider().createCdcPageSink(null, session, real.handle())) {
                    scenario.emit(sink);
                    elected = sink.finishWithMetadata();
                    var receipt = org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt.decode(elected);
                    receipt.requireAllocation(original.allocation());
                    assertThat(receipt.outputs()).extracting(row -> row.object().uri())
                            .containsExactlyElementsOf(scenario.expectedOutputs(original.allocation()));
                    assertThat(receipt.task()).isEqualTo(request);
                    receipt.requireOperation(scenario.writeMode());
                    assertThat(original.allocation().uris()).hasSize(scenario.appendOnly() ? 1 : 2);
                }
                taskJournal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(
                        System.currentTimeMillis(), owner.ownerId()), owner.executionId(), taskId, WORKER,
                        "FINISHED", 1, 1, null, new TaskStateEvent.ReportAuthority(
                                owner.ownerIncarnation(), owner.fencingToken())));
            }
        }
        assertThat(authority.parent(planned.declaration().deployment(),
                new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs")),
                java.util.OptionalLong.empty()).parent().identity().snapshot()).isEqualTo(handle.baseSnapshotId());
        var auth = originalCdcAuthorization(planned, scenario);
        var fragments = List.of(elected);
        String fingerprint = org.pangrova.connector.api.commit.WriteCommitFingerprint.compute(
                new org.pangrova.connector.api.commit.WriteCommitFingerprint.Intent(owner.executionId(),
                        "tenant", "lake", "db.docs", scenario.writeMode(), handle.baseSnapshotId(), binding.toByteArray(),
                        "alice", auth, null, source), fragments);
        var intent = new org.pangrova.persistence.query.api.commit.WriteCommitEntry(owner.executionId(),
                "lake", "db.docs", org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING,
                System.currentTimeMillis(), fragments, scenario.writeMode(), fingerprint, "tenant", "alice", auth,
                handle.baseSnapshotId(), binding.toByteArray(), fingerprint, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), null, null, source);
        var plan = new CatalogWriteObjectReservation.Plan(owner.executionId(), fingerprint, planned.declaration().deployment(),
                "tenant", "db", "docs", planned.tableId(), UUID.fromString(meta.uuid()), handle.baseSnapshotId(),
                provider, original.allocation().scope());
        var fixture = new IcebergWriteObjectAuthorityIntegrationTest.Fixture(owner, intent, meta, planned.location(),
                plan, planned.authority(), planned.declaration());
        var journal = new JdbcWriteCommitJournal(db);
        var published = new java.util.concurrent.atomic.AtomicReference<
                org.pangrova.connector.api.commit.NativeWriteFinalization>();
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(Map.of(partition, 10L));
        var commit = new org.pangrova.coordinator.streaming.CdcWriteCommitCoordinator(journal, entry -> {
            try {
                if (empty) {
                    fixture.authority().commitEmptyIssuedIcebergCdc(fixture.owner(), fixture.plan(),
                            meta.metadataFileLocation(), (originalIntent, declaration, reservation, ignored) ->
                                    format.verifyEmptyCdc(org.pangrova.protocol.catalog.IcebergOriginalWriteIntent.of(
                                            originalIntent.catalogName(), originalIntent.tableName(),
                                            originalIntent.writeMode(), originalIntent.commitContext(),
                                            originalIntent.fragments()), declaration, reservation));
                } else {
                    published.set(write(fixture, meta.metadataFileLocation(), stores, spool));
                }
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }, (actual, key) -> {
            assertThat(journal.isCommitted(intent.queryId())).isTrue();
            assertThat(offsets.acknowledgeCommitted(stream, key)).isEqualTo(Map.of(partition, 11L));
        });
        commit.commit(intent);
        assertThat(adoptedCount(db, owner.executionId())).isEqualTo(scenario.slots);
        if (scenario.appendOnly()) assertOriginalInsertSlot(db, owner.executionId(), empty);
        var members = new HashMap<>(parent.members());
        if (!empty) members.putAll(inventory(fixture));
        try (var io = fileIo(fixture, stores, spool, members); var catalog = catalog(fixture, io)) {
            var table = catalog.loadTable(TABLE);
            assertCdcRows(table, handle.baseSnapshotId(), scenario.parentRows());
            if (empty) {
                assertThat(published.get()).isNull();
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(handle.baseSnapshotId());
                assertCdcRows(table, table.currentSnapshot().snapshotId(), 7L);
            } else {
                assertThat(published.get()).isNotNull();
                assertThat(table.currentSnapshot().parentId()).isEqualTo(handle.baseSnapshotId());
                assertThat(table.currentSnapshot().operation()).isEqualTo(scenario.operation);
                assertCdcRows(table, table.currentSnapshot().snapshotId(), scenario.current.toArray(Long[]::new));
            }
        }
        if (empty) {
            try (var c = db.getConnection(); var q = c.prepareStatement("""
                    SELECT publication_started,published_version,manifest_sha256 FROM write_commit_journal
                     WHERE query_id=? AND state='COMMITTED'
                    """)) {
                q.setString(1, intent.queryId());
                try (var r = q.executeQuery()) {
                    assertThat(r.next()).isTrue();
                    assertThat(r.getBoolean(1)).isFalse();
                    assertThat(r.getObject(2)).isNull();
                    assertThat(r.getObject(3)).isNull();
                }
            }
        } else {
            assertThat(write(fixture, meta.metadataFileLocation(), stores, spool)).isEqualTo(published.get());
        }
        commit.commit(intent);
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(Map.of(partition, 11L));
        return new CdcAccepted(fixture, published.get());
    }

    private static void assertOriginalInsertSlot(DataSource db, String execution, boolean empty) throws SQLException {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT issued_slot FROM write_commit_reserved_objects WHERE execution_id=? AND issued_event IS NOT NULL
                """)) {
            q.setString(1, execution);
            try (var rows = q.executeQuery()) {
                if (!empty) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isZero();
                    assertThat(rows.wasNull()).isFalse();
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static org.pangrova.streaming.api.checkpoint.StreamState originalCdcStream(DataSource db,
            org.pangrova.execution.api.ownership.ExecutionAnchor owner, CdcCase scenario) throws Exception {
        try (var c = db.getConnection(); var sql = c.prepareStatement(
                "INSERT INTO security_grants(role_name,privilege,object_type,catalog_name,schema_name,table_name)"
                        + " VALUES('writer',?,'TABLE','lake','db','docs')")) {
            for (String privilege : scenario.privileges) {
                if ("INSERT".equals(privilege)) continue;
                sql.setString(1, privilege);
                sql.executeUpdate();
            }
        }
        var stream = new org.pangrova.streaming.api.checkpoint.StreamState("original-cdc", "tenant",
                "original-cdc-checkpoint", org.pangrova.streaming.api.enums.StreamLifecycleState.RUNNING,
                "lake.db.docs", "kafka", Map.of("topic", "events"), "debezium-json",
                Map.of(org.pangrova.coordinator.streaming.CdcWriteAuthority.PRIVILEGES_PROPERTY,
                        String.join(",", scenario.privileges)),
                "alice", owner.ownerId(), 1L, 1, null, 0L, 0L, 0L, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH);
        assertThat(new org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore(db).createState(stream))
                .isTrue();
        var extent = new org.pangrova.common.cdc.CdcSourceInventory("kafka", "original-cdc-source",
                List.of(new org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent("events", 0, 10, 11)));
        var offsets = new org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore(db);
        var partition = new org.pangrova.streaming.api.checkpoint.TopicPartitionOffset("events", 0);
        assertThat(offsets.freezeObservedPositions(stream, extent, Map.of(partition,
                new org.pangrova.streaming.api.source.CdcInitialPosition(
                        org.pangrova.streaming.api.enums.CdcInitialPositionOrigin.EARLIEST, 10, 11, 10))))
                .isEqualTo(Map.of(partition, 10L));
        return stream;
    }

    private static org.pangrova.connector.api.commit.WriteAuthorizationReceipt originalCdcAuthorization(
            IcebergWriteObjectAuthorityIntegrationTest.Planned planned, CdcCase scenario) {
        var target = new org.pangrova.connector.api.metadata.table.QualifiedTableName("lake", "db", "docs");
        var permissions = scenario.privileges.stream().map(name ->
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission(
                        target, java.util.Set.of(), org.pangrova.security.api.enums.Privilege.valueOf(name),
                        org.pangrova.security.api.enums.AuthorizedReadMode.NONE,
                        org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot.empty()))
                .toList();
        return org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.encodeWriteReceipt(
                new org.pangrova.security.api.authorization.DeferredAuthorizationScope(permissions,
                        java.util.Optional.of(
                                new org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot(
                                        planned.auth().declaration(), List.of()))));
    }

    private static void assertCdcRows(org.apache.iceberg.Table table, long snapshot, Long... expected)
            throws IOException {
        var actual = new ArrayList<Long>();
        try (var rows = org.apache.iceberg.data.IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) actual.add((Long) row.getField("id"));
        }
        assertThat(actual).containsExactlyInAnyOrder(expected);
    }

    private static void exerciseOriginalRole(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        var parent = appendParent(db, provider, endpoint, stores, spool, null);
        var append = IcebergWriteObjectAuthorityIntegrationTest.planAppend(
                db, parent.fixture(), parent.metadata(), stores);
        var appended = originalRoleWrite(db, append, parent, stores, spool, 9L, 7L, 9L);
        var overwrite = IcebergWriteObjectAuthorityIntegrationTest.planOverwrite(
                db, appended.fixture(), appended.metadata(), stores);
        var replaced = originalRoleWrite(db, overwrite, appended, stores, spool, 77L, 77L);
        assertThat(replaced.metadata().currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);
        assertRowsUnordered(replaced.fixture(), stores, spool, replaced.members(),
                parent.metadata().currentSnapshot().snapshotId(), 7L);
        assertRowsUnordered(replaced.fixture(), stores, spool, replaced.members(),
                appended.metadata().currentSnapshot().snapshotId(), 7L, 9L);
    }

    private static Accepted originalRoleWrite(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Planned draft,
            Accepted previous, Supplier<ObjectStoreAccessorProvider> stores, Path spool, long value,
            Long... expected) throws Exception {
        return originalRoleWrite(db, draft, previous.metadata(), previous.members(), stores, spool, value, expected);
    }

    static void originalInitialRoleWrite(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Planned draft,
            TableMetadata empty, Map<String, CatalogObjectMembership.Receipt> seed,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        var accepted = originalRoleWrite(db, draft, empty, seed, stores, spool, 7L, 7L);
        assertThat(accepted.metadata().currentSnapshot().sequenceNumber()).isOne();
        assertThat(accepted.members()).containsKey(empty.metadataFileLocation());
    }

    static Accepted originalRoleWrite(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Planned draft,
            TableMetadata previous, Map<String, CatalogObjectMembership.Receipt> previousMembers,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, long value, Long... expected) throws Exception {
        var binding = WriteOutputBinding.parseFrom(draft.binding());
        var serialized = binding.getConnector().getOutputHandle();
        var codec = new IcebergOutputHandleCodec();
        var handle = ((IcebergOutputTableHandle) codec.deserialize(serialized.getCodecVersion(),
                serialized.getPayload().toByteArray())).asOriginalPublication();
        byte[] payload = codec.serialize(handle);
        binding = binding.toBuilder().setConnector(binding.getConnector().toBuilder().setOutputHandle(
                serialized.toBuilder().setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                        .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(payload))))
                .build();
        var planned = new IcebergWriteObjectAuthorityIntegrationTest.Planned(draft.owner(), draft.metadata(),
                draft.location(), draft.tableId(), draft.declaration(), draft.writeMode(), binding.toByteArray(),
                draft.auth(), draft.authority());
        var authority = new org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads(db);
        var format = new org.pangrova.connector.iceberg.IcebergSdkOriginalWriteFormat();
        var resolved = new HashMap<>(draft.declaration().properties());
        String prefix = "native.storage." + draft.location().profile().type().name()
                .toLowerCase(java.util.Locale.ROOT) + ".";
        resolved.put(prefix + "access-key", "fixture");
        resolved.put(prefix + "secret-key", "fixture");
        byte[] winner;
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            var original = issue(taskJournal, planned, binding, handle, 0);
            var selected = authority.parent(draft.declaration().deployment(),
                    new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                            new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs")),
                    java.util.OptionalLong.empty());
            assertThat(selected.parent().identity().metadataUri()).isEqualTo(previous.metadataFileLocation());
            assertThat(format.allocateWorker(original.request(), draft.declaration(), selected.parent()).allocation())
                    .isEqualTo(original.allocation());
            var session = org.pangrova.worker.connector.session.TaskConnectorSession.from(
                    original.request().getSecurity(), original.request().getAttempt(), "lake", Map.of());
            var registry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(db);
            var worker = registerOriginalWorker(registry);
            var exchange = new org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange(
                    id -> original.allocation().taskId().equals(id)
                            ? org.pangrova.protocol.rest.task.SubmitTaskRequest.from(original.request()) : null,
                    id -> WORKER, task -> format.reopenWorker(task, draft.declaration()), authority);
            var unrelated = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                    id -> null, new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker(), ignored -> {
                        throw new AssertionError("Original Iceberg cannot borrow another format write owner");
                    });
            try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(
                        Files.createTempDirectory(spool, "original-iceberg-tls-"));
                    var control = new OrdinaryFileCustodyTestTransport(ca, registry, worker, unrelated,
                            java.util.Optional.empty(), java.util.Optional.of(exchange))) {
                var resources = format.workerResources(original.request(), draft.declaration(), resolved, session,
                        control.reporter().icebergOriginalReadAccess().orElseThrow(), spool, 16L * 1024 * 1024);
                winner = IssuedSdkWorkerTestDriver.produce(original.request(), handle,
                        () -> "INSERT".equals(handle.writeMode())
                                ? resources.pageSinkProvider().createPageSink(null, session, resources.handle())
                                : resources.pageSinkProvider().createOverwritePageSink(null, session, resources.handle()),
                        value);
                finish(taskJournal, planned, original, "FINISHED");
            }
        }
        var fixture = planned.record(db, List.of(winner));
        String base = previous.metadataFileLocation();
        var result = write(fixture, base, stores, spool);
        var members = new HashMap<>(previousMembers);
        members.putAll(inventory(fixture));
        var metadata = assertRowsUnordered(fixture, stores, spool, members, null, expected);
        assertThat(write(fixture, base, stores, spool)).isEqualTo(result);
        var intent = fixture.intent();
        var counts = format.committedWrite(org.pangrova.protocol.catalog.IcebergOriginalWriteIntent.of(
                intent.catalogName(), intent.tableName(), intent.writeMode(), intent.commitContext(),
                intent.fragments()));
        assertThat(counts.rowsWritten()).isEqualTo(1L);
        assertThat(counts.affectedRows()).isEqualTo("INSERT".equals(intent.writeMode()) ? 1L : null);
        return new Accepted(fixture, metadata, Map.copyOf(members), result, base);
    }

    static org.pangrova.coordination.api.membership.WorkerRegistrationIdentity registerOriginalWorker(
            org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry registry) {
        var worker = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                WORKER, WORKER_DOMAIN, WORKER_INCARNATION);
        long now = System.currentTimeMillis();
        registry.register(new org.pangrova.coordination.api.membership.WorkerSnapshot(WORKER, "localhost",
                8081, 8082, 2, null, List.of(), "NONE", 0, 0, 1024L * 1024 * 1024,
                now, now, 8083, null, java.util.Base64.getEncoder().encodeToString(
                        org.pangrova.testing.testkit.function.ActualNativeCatalogue.bytes()),
                worker.admissionDomainId(), worker.incarnationId()));
        return worker;
    }

    /** Drives actual production PageSink and SDK JDBC pointer without a public scheduler route. */
    public static void exercise(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws Exception {
        exercise(db, provider, endpoint, stores, spool, null);
    }

    /** Optional actual provider fixture can omit the original PUT version for one otherwise valid attempt. */
    public static void exercise(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, Consumer<Boolean> missingAck) throws Exception {
        appendParent(db, provider, endpoint, stores, spool, missingAck);
    }

    private static Accepted appendParent(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, Consumer<Boolean> missingAck) throws Exception {
        return appendParent(db, provider, endpoint, stores, spool, missingAck, new Long[] {7L});
    }

    private static Accepted appendParent(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, Consumer<Boolean> missingAck, Long[] initialRows)
            throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        var planned = IcebergWriteObjectAuthorityIntegrationTest.prepareInitial(db, provider, endpoint, stores);
        var journal = new JdbcWriteCommitJournal(db);
        var binding = WriteOutputBinding.parseFrom(planned.binding());
        var output = binding.getConnector().getOutputHandle();
        var handle = (IcebergOutputTableHandle) new IcebergOutputHandleCodec().deserialize(output.getCodecVersion(),
                output.getPayload().toByteArray());

        Issued winner;
        Issued loser;
        Issued cancelled;
        Issued empty;
        Issued uncertain = null;
        byte[] selected;
        // The real durable pre-dispatch journal exists before any object PUT or logical winner intent.
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            winner = issue(taskJournal, planned, binding, handle, 0);
            loser = issue(taskJournal, planned, binding, handle, 1);
            cancelled = issue(taskJournal, planned, binding, handle, 2);
            empty = issue(taskJournal, planned, binding, handle, 3);
            selected = produce(planned, handle, winner, stores, spool, initialRows);
            byte[] losing = produce(planned, handle, loser, stores, spool, 11L);
            assertThat(IcebergWorkerWriteReceipt.decode(losing).object().uri()).isEqualTo(loser.allocation().uri());
            finish(taskJournal, planned, winner, "FINISHED");
            finish(taskJournal, planned, loser, "FINISHED");
            cancel(planned, handle, cancelled, stores, spool);
            finish(taskJournal, planned, cancelled, "CANCELLED");
            try (var sink = sink(planned, handle, empty, stores, spool)) {
                assertThat(sink.finishWithMetadata()).isEmpty();
            }
            finish(taskJournal, planned, empty, "FINISHED");
            if (missingAck != null) {
                uncertain = issue(taskJournal, planned, binding, handle, 4);
                var unknown = uncertain;
                missingAck.accept(true);
                try {
                    assertThatThrownBy(() -> produce(planned, handle, unknown, stores, spool, 101L))
                            .isInstanceOf(RuntimeException.class);
                } finally {
                    missingAck.accept(false);
                }
                // No FINISHED report or synthesized receipt from the current object.
            }
        }
        int originalAttempts = uncertain == null ? 4 : 5;
        assertThat(journal.getEntry(planned.owner().executionId())).isEmpty();
        assertThat(issuedCount(db, planned.owner().executionId())).isEqualTo(originalAttempts);
        assertThat(adoptedCount(db, planned.owner().executionId())).isZero();

        // Only the elected original envelope becomes the durable winning fragment.
        var receipt = IcebergWorkerWriteReceipt.decode(selected);
        assertThat(receipt.object().uri()).isEqualTo(winner.allocation().uri());
        var fixture = planned.record(db, List.of(selected));
        String digest = IcebergIssuedWrite.originalOutputHandleSha256(planned.binding());
        var restored = receipt.restoreAllocation(fixture.plan(), digest);
        assertThat(restored).isEqualTo(winner.allocation());
        assertThat(restored.matchesOriginalOwner(planned.owner().ownerId(), planned.owner().ownerIncarnation(),
                planned.owner().fencingToken())).isTrue();
        assertThat(restored.matchesCanonicalSeal(winner.allocation().canonicalSeal())).isTrue();
        assertThat(restored.matchesCanonicalSeal(loser.allocation().canonicalSeal())).isFalse();
        assertThat(receipt.encode()).containsExactly(selected);
        String base = initialize(fixture, stores, spool);
        assertThatThrownBy(() -> fixture.authority().writeIceberg(fixture.owner(), fixture.plan(), base,
                (intent, declaration, authority, originalBase, admitted) -> {
                    throw new AssertionError("Unadopted original Worker ACK must not reach SDK staging");
                })).hasMessageContaining("no independently verified original adopted ACK");
        var interrupted = interruptFinalConfirmation(fixture, base, stores, spool);
        assertThat(journal.getReceipt(planned.owner().executionId())).isEmpty();
        installJournalFailure(db);
        try {
            assertThatThrownBy(() -> write(fixture, base, stores, spool))
                    .hasMessageContaining("transaction is unconfirmed");
            assertAdopted(db, winner.eventId(), receipt);
            assertRecovered(fixture, interrupted);
            assertThat(journal.getReceipt(planned.owner().executionId())).isEmpty();
        } finally {
            removeJournalFailure(db);
        }
        var outcome = write(fixture, base, stores, spool);
        assertThat(adoptedCount(db, planned.owner().executionId())).isEqualTo(1);
        assertAdopted(db, winner.eventId(), receipt);
        assertThat(journal.getReceipt(planned.owner().executionId()).orElseThrow().publication()).isEqualTo(outcome);
        var inventory = inventory(fixture);
        assertThat(inventory).containsKey(winner.allocation().uri())
                .doesNotContainKeys(loser.allocation().uri(), cancelled.allocation().uri(), empty.allocation().uri());
        if (uncertain != null) assertThat(inventory).doesNotContainKey(uncertain.allocation().uri());
        assertThat(issuedCount(db, planned.owner().executionId())).isEqualTo(originalAttempts);
        var metadata = assertRows(fixture, stores, spool, inventory, null, initialRows);
        // Reconcile the exact actual winner again; neither provider PUT nor SDK candidate creation is repeated.
        assertThat(fixture.authority().writeIssuedIceberg(fixture.owner(), fixture.plan(), base,
                (authority, slot) -> { throw new AssertionError("Verified original ACK was reread"); },
                (intent, declaration, authority, originalBase, admitted) -> {
                    throw new AssertionError("Accepted Worker append was restaged");
                })).isEqualTo(outcome);
        return new Accepted(fixture, metadata, inventory, outcome, base);
    }

    record Accepted(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, TableMetadata metadata,
            Map<String, CatalogObjectMembership.Receipt> members,
            org.pangrova.connector.api.commit.NativeWriteFinalization outcome, String initialBase) {}

    static void exerciseOverwrite(DataSource db, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool, Consumer<Boolean> missingAck) throws Exception {
        var parent = appendParent(db, provider, endpoint, stores, spool, null);
        var planned = IcebergWriteObjectAuthorityIntegrationTest.planOverwrite(db, parent.fixture(),
                parent.metadata(), stores);
        var journal = new JdbcWriteCommitJournal(db);
        var binding = WriteOutputBinding.parseFrom(planned.binding());
        var output = binding.getConnector().getOutputHandle();
        var handle = (IcebergOutputTableHandle) new IcebergOutputHandleCodec().deserialize(output.getCodecVersion(),
                output.getPayload().toByteArray());
        Issued winner;
        Issued loser;
        Issued cancelled;
        Issued empty;
        Issued uncertain = null;
        byte[] selected;
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            winner = issue(taskJournal, planned, binding, handle, 0);
            loser = issue(taskJournal, planned, binding, handle, 1);
            cancelled = issue(taskJournal, planned, binding, handle, 2);
            empty = issue(taskJournal, planned, binding, handle, 3);
            selected = produce(planned, handle, winner, stores, spool, 77L);
            byte[] losing = produce(planned, handle, loser, stores, spool, 88L);
            IcebergWorkerWriteReceipt.decode(losing).requireOperation(IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE);
            finish(taskJournal, planned, winner, "FINISHED");
            finish(taskJournal, planned, loser, "FINISHED");
            cancel(planned, handle, cancelled, stores, spool);
            finish(taskJournal, planned, cancelled, "CANCELLED");
            try (var sink = sink(planned, handle, empty, stores, spool)) {
                assertThat(sink.finishWithMetadata()).isEmpty();
            }
            finish(taskJournal, planned, empty, "FINISHED");
            if (missingAck != null) {
                uncertain = issue(taskJournal, planned, binding, handle, 4);
                var unknown = uncertain;
                missingAck.accept(true);
                try {
                    assertThatThrownBy(() -> produce(planned, handle, unknown, stores, spool, 101L))
                            .isInstanceOf(RuntimeException.class);
                } finally {
                    missingAck.accept(false);
                }
            }
        }
        int attempts = uncertain == null ? 4 : 5;
        assertThat(issuedCount(db, planned.owner().executionId())).isEqualTo(attempts);
        assertThat(adoptedCount(db, planned.owner().executionId())).isZero();
        assertThat(journal.getEntry(planned.owner().executionId())).isEmpty();
        var receipt = IcebergWorkerWriteReceipt.decode(selected);
        receipt.requireOperation(IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE);
        assertThatThrownBy(() -> receipt.requireOperation(IcebergPublicationOperation.APPEND)).hasMessageContaining("original write operation");
        assertThat(receipt.object().uri()).isEqualTo(winner.allocation().uri());
        assertThat(receipt.encode()).containsExactly(selected);
        var fixture = planned.record(db, List.of(selected));
        assertThat(receipt.restoreAllocation(fixture.plan(), IcebergIssuedWrite.originalOutputHandleSha256(planned.binding())))
                .isEqualTo(winner.allocation());
        String base = parent.metadata().metadataFileLocation();
        assertThatThrownBy(() -> fixture.authority().writeIceberg(fixture.owner(), fixture.plan(), base,
                (intent, declaration, authority, originalBase, admitted) -> {
                    throw new AssertionError("Unadopted overwrite ACK reached SDK staging");
                })).hasMessageContaining("no independently verified original adopted ACK");
        var interrupted = interruptFinalConfirmation(fixture, base, stores, spool);
        assertThat(journal.getReceipt(planned.owner().executionId())).isEmpty();
        installJournalFailure(db);
        try {
            assertThatThrownBy(() -> write(fixture, base, stores, spool)).hasMessageContaining("transaction is unconfirmed");
            assertAdopted(db, winner.eventId(), receipt);
            assertRecovered(fixture, interrupted);
            assertThat(journal.getReceipt(planned.owner().executionId())).isEmpty();
        } finally {
            removeJournalFailure(db);
        }
        var outcome = write(fixture, base, stores, spool);
        assertAdopted(db, winner.eventId(), receipt);
        assertThat(adoptedCount(db, planned.owner().executionId())).isEqualTo(1);
        assertThat(issuedCount(db, planned.owner().executionId())).isEqualTo(attempts);
        assertThat(journal.getReceipt(planned.owner().executionId()).orElseThrow().publication()).isEqualTo(outcome);
        var current = inventory(fixture);
        assertThat(current).containsKey(winner.allocation().uri())
                .doesNotContainKeys(loser.allocation().uri(), cancelled.allocation().uri(), empty.allocation().uri());
        if (uncertain != null) assertThat(current).doesNotContainKey(uncertain.allocation().uri());
        var admitted = new HashMap<>(parent.members());
        admitted.putAll(current);
        var metadata = assertRows(fixture, stores, spool, admitted, null, 77L);
        assertThat(metadata.currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);
        assertThat(metadata.currentSnapshot().parentId()).isEqualTo(parent.metadata().currentSnapshot().snapshotId());
        assertRows(fixture, stores, spool, admitted, parent.metadata().currentSnapshot().snapshotId(), 7L);
        assertThat(fixture.authority().writeIssuedIceberg(fixture.owner(), fixture.plan(), base,
                (authority, slot) -> { throw new AssertionError("Verified overwrite ACK reread"); },
                (intent, declaration, authority, originalBase, retained) -> {
                    throw new AssertionError("Accepted Worker overwrite restaged");
                })).isEqualTo(outcome);
        assertThat(write(parent.fixture(), parent.initialBase(), stores, spool)).isEqualTo(parent.outcome());
    }

    private record Acknowledged(CatalogWriteObjectReservation slot, ExactObjectRevision revision) {}

    private static Acknowledged interruptFinalConfirmation(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            String base, Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        var interrupted = new AtomicReference<Acknowledged>();
        assertThatThrownBy(() -> fixture.authority().writeIssuedIceberg(fixture.owner(), fixture.plan(), base,
                (authority, slot) -> IcebergReservedFileIO.recoverAcknowledged(authority, slot,
                        fixture.location(), stores.get()),
                (intent, declaration, authority, originalBase, admitted) -> IcebergWriteCandidate.prepare(
                        IcebergWriteIntentFixtures.originalIntent(intent), declaration, new InterruptedMetadata(authority, interrupted), originalBase, admitted,
                        stores.get(), spool, limits())))
                .isInstanceOf(org.apache.iceberg.exceptions.RuntimeIOException.class)
                .hasRootCauseMessage("Ordinary issued metadata confirmation interrupted");
        var original = interrupted.get();
        assertThat(original).isNotNull();
        assertThat(recorded(fixture, original.slot()).state()).isEqualTo(CatalogWriteObjectState.ACKNOWLEDGED);
        assertThat(recorded(fixture, original.slot()).original()).contains(original.revision());
        return original;
    }

    private static void assertRecovered(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Acknowledged interrupted) throws IOException {
        var state = recorded(fixture, interrupted.slot());
        assertThat(state.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
        assertThat(state.original()).contains(interrupted.revision());
    }

    private static CatalogWriteObjectReservation.Recorded recorded(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, CatalogWriteObjectReservation slot)
            throws IOException {
        var authority = fixture.authority().bind(fixture.owner(), fixture.plan());
        UUID after = null;
        while (true) {
            var page = authority.recoverPage(after, 32);
            if (page.isEmpty()) throw new IllegalStateException("Original acknowledged metadata is absent");
            for (var record : page) {
                if (record.slot().equals(slot)) return record;
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    /** Ordinary interruption after the real provider PUT and exact original durable ACK. */
    private static final class InterruptedMetadata implements CatalogWriteObjectReservation.Authority {
        private final CatalogWriteObjectReservation.Authority original;
        private final AtomicReference<Acknowledged> interrupted;

        InterruptedMetadata(CatalogWriteObjectReservation.Authority original,
                AtomicReference<Acknowledged> interrupted) {
            this.original = original;
            this.interrupted = interrupted;
        }
        @Override public CatalogWriteObjectReservation.Plan plan() { return original.plan(); }
        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum)
                throws IOException { return original.recoverPage(after, maximum); }
        @Override public CatalogWriteObjectReservation reserve(String uri, long bytes, String digest)
                throws IOException { return original.reserve(uri, bytes, digest); }
        @Override public void start(CatalogWriteObjectReservation slot) throws IOException { original.start(slot); }
        @Override public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision revision)
                throws IOException { original.acknowledge(slot, revision); }
        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot)
                throws IOException { return original.acknowledged(slot); }
        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,
                ExactObjectRevision revision, String digest) throws IOException {
            if (slot.uri().contains(plan().fingerprint())
                    && interrupted.compareAndSet(null, new Acknowledged(slot, revision))) {
                assertThat(original.acknowledged(slot)).isEqualTo(revision);
                throw new IOException("Ordinary issued metadata confirmation interrupted");
            }
            return original.confirm(slot, revision, digest);
        }
    }

    private static org.pangrova.connector.api.commit.NativeWriteFinalization write(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture, String base,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) throws IOException {
        return fixture.authority().writeIssuedIceberg(fixture.owner(), fixture.plan(), base,
                (authority, slot) -> IcebergReservedFileIO.recoverAcknowledged(authority, slot,
                        fixture.location(), stores.get()),
                (intent, declaration, authority, originalBase, admitted) ->
                        IcebergWriteCandidate.prepare(IcebergWriteIntentFixtures.originalIntent(intent),
                                declaration, authority, originalBase, admitted,
                                stores.get(), spool, limits()));
    }

    private static void installJournalFailure(DataSource db) throws SQLException {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.execute("""
                    CREATE FUNCTION test_fail_issued_iceberg_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.state='COMMITTED' THEN RAISE EXCEPTION 'test transaction rollback'; END IF;
                        RETURN NEW;
                    END;
                    $$
                    """);
            s.execute("""
                    CREATE TRIGGER test_fail_issued_iceberg_commit BEFORE UPDATE ON write_commit_journal
                    FOR EACH ROW EXECUTE FUNCTION test_fail_issued_iceberg_commit()
                    """);
        }
    }

    private static void removeJournalFailure(DataSource db) throws SQLException {
        try (var c = db.getConnection(); var s = c.createStatement()) {
            s.execute("DROP TRIGGER test_fail_issued_iceberg_commit ON write_commit_journal");
            s.execute("DROP FUNCTION test_fail_issued_iceberg_commit()");
        }
    }

    record Issued(UUID eventId, TaskRequest request, IcebergIssuedWrite allocation,
            IcebergIssuedPageSink.Permit permit) {}

    static Issued issue(JdbcQueryStateJournal journal, IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            WriteOutputBinding binding, IcebergOutputTableHandle handle, int partition) {
        var owner = p.owner();
        String taskId = "issued-" + partition;
        var builder = CanonicalTaskRequestTestFixture.builder(taskId, owner.executionId(), 1, partition,
                TaskKind.TASK_KIND_WRITE, new byte[]{1, 2, 3});
        builder.setAttempt(builder.getAttempt().toBuilder().setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                        .setFencingToken(owner.fencingToken()))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(WORKER_DOMAIN).setIncarnationId(WORKER_INCARNATION)));
        builder.setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"));
        builder.setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                .setTargetTable("lake.db.docs").setWriteMode(handle.writeMode()).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setOutputBinding(binding)));
        if (handle.requiresOriginalSdkPublication()) {
            builder.setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                    .setGrantId("iceberg-original-fixture-" + taskId).setCpuSlots(1)
                    .setNativeMemoryBytes(64L * 1024 * 1024).setJvmHeapBytes(128L * 1024 * 1024)
                    .setSpillBytes(16L * 1024 * 1024).setObjectStoreWriteBytes(16L * 1024 * 1024)
                    .setObjectStoreReadBytes(32L * 1024 * 1024));
        }
        var request = builder.build();
        var allocation = IcebergIssuedPageSink.allocate(request, p.declaration(), handle);
        var physical = new PhysicalWriteIssuance(allocation.tenant(), "iceberg", allocation.deployment().catalog(),
                allocation.deployment().incarnation(), allocation.deployment().revision(), allocation.qualifiedTable(),
                allocation.outputHandleSha256(), allocation.baseSnapshot(), allocation.executionId(),
                allocation.generation(), allocation.uri(), allocation.allocationSha256());
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                allocation.seal().toByteArray(), physical);
        journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), taskId, WORKER,
                "SCHEDULED", 1, 0, issuance)));
        return new Issued(context.eventId(), request, allocation, new IcebergIssuedPageSink.Permit(allocation));
    }

    static void finish(JdbcQueryStateJournal journal, IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            Issued issued, String state) {
        var owner = p.owner();
        journal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(),
                owner.ownerId()), owner.executionId(), issued.allocation().taskId(), WORKER, state, 1, 1, null,
                new TaskStateEvent.ReportAuthority(owner.ownerIncarnation(), owner.fencingToken())));
    }

    private static IcebergIssuedPageSink sink(IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            IcebergOutputTableHandle handle, Issued issued, Supplier<ObjectStoreAccessorProvider> stores, Path spool) {
        return IcebergIssuedPageSink.open(issued.permit(), handle, p.metadata(), p.location(),
                stores.get(), spool, limits());
    }

    private static byte[] produce(IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            IcebergOutputTableHandle handle, Issued issued, Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            long value) throws IOException {
        return produce(p, handle, issued, stores, spool, new Long[] {value});
    }

    private static byte[] produce(IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            IcebergOutputTableHandle handle, Issued issued, Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Long[] values) throws IOException {
        byte[] receipt = IssuedSdkWorkerTestDriver.produce(issued.request(), handle,
                () -> sink(p, handle, issued, stores, spool), values);
        assertThatThrownBy(() -> sink(p, handle, issued, stores, spool))
                .hasMessageContaining("already opened");
        return receipt;
    }

    private static void cancel(IcebergWriteObjectAuthorityIntegrationTest.Planned p,
            IcebergOutputTableHandle handle, Issued issued, Supplier<ObjectStoreAccessorProvider> stores, Path spool) {
        try (var sink = sink(p, handle, issued, stores, spool)) {
            sink.appendPage(new Page(List.of("id"), List.of(TypedRow.fromRawMap(Map.of("id", 99L)))));
            sink.abort();
        }
    }

    private static String initialize(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool) {
        try (var io = fileIo(fixture, stores, spool, Map.of())) {
            String uri = fixture.plan().scope().tableRoot() + "/metadata/00000-" + UUID.randomUUID()
                    + ".metadata.json";
            TableMetadataParser.write(fixture.metadata(), io.newOutputFile(uri));
            try (var catalog = catalog(fixture, io)) {
                catalog.registerTable(TABLE, uri);
                io.freeze();
                return uri;
            }
        }
    }

    private static IcebergReservedFileIO.Limits limits() {
        return new IcebergReservedFileIO.Limits(8 * 1024 * 1024, 16 * 1024 * 1024, 4096, 4);
    }

    private static IcebergReservedFileIO fileIo(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Map<String, CatalogObjectMembership.Receipt> admitted) {
        return IcebergReservedFileIO.open(fixture.authority().bind(fixture.owner(), fixture.plan()),
                fixture.location(), stores.get(), spool, limits(), admitted);
    }

    private static JdbcCatalog catalog(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            org.apache.iceberg.io.FileIO io) {
        var catalog = new JdbcCatalog(ignored -> io, null, true);
        catalog.initialize(fixture.declaration().deployment().catalog(), fixture.declaration().properties());
        return catalog;
    }

    static Map<String, CatalogObjectMembership.Receipt> inventory(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture) throws IOException {
        var authority = fixture.authority().bind(fixture.owner(), fixture.plan());
        var result = new HashMap<String, CatalogObjectMembership.Receipt>();
        UUID after = null;
        while (true) {
            var page = authority.recoverPage(after, 2);
            if (page.isEmpty()) return Map.copyOf(result);
            for (var row : page) {
                assertThat(row.state()).isEqualTo(CatalogWriteObjectState.VERIFIED);
                var slot = row.slot();
                result.put(slot.uri(), slot.verified(row.original().orElseThrow(), slot.sha256()));
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    private static TableMetadata assertRows(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Map<String, CatalogObjectMembership.Receipt> members, Long snapshot, Long... expected) throws IOException {
        return assertRows(fixture, stores, spool, members, snapshot, true, expected);
    }

    static TableMetadata assertRowsUnordered(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Map<String, CatalogObjectMembership.Receipt> members, Long snapshot, Long... expected) throws IOException {
        return assertRows(fixture, stores, spool, members, snapshot, false, expected);
    }

    private static TableMetadata assertRows(IcebergWriteObjectAuthorityIntegrationTest.Fixture fixture,
            Supplier<ObjectStoreAccessorProvider> stores, Path spool,
            Map<String, CatalogObjectMembership.Receipt> members, Long snapshot, boolean ordered,
            Long... expected) throws IOException {
        try (var io = fileIo(fixture, stores, spool, members); var catalog = catalog(fixture, io)) {
            var table = catalog.loadTable(TABLE);
            var found = new ArrayList<Long>();
            var scan = table.newScan();
            if (snapshot != null) scan = scan.useSnapshot(snapshot);
            try (var tasks = scan.planFiles()) {
                for (var task : tasks) {
                    try (var records = Parquet.read(io.newInputFile(task.file().location()))
                            .project(table.schema())
                            .createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema))
                            .<Record>build()) {
                        for (var row : records) found.add((Long) row.getField("id"));
                    }
                }
            }
            if (ordered) assertThat(found).containsExactly(expected);
            else assertThat(found).containsExactlyInAnyOrder(expected);
            return ((HasTableOperations) table).operations().current();
        }
    }

    private static long issuedCount(DataSource db, String execution) throws SQLException {
        return count(db, "SELECT count(*) FROM physical_write_issuance_inventory WHERE query_id=?", execution);
    }

    private static long adoptedCount(DataSource db, String execution) throws SQLException {
        return count(db, "SELECT count(*) FROM write_commit_reserved_objects "
                + "WHERE execution_id=? AND issued_event IS NOT NULL", execution);
    }

    private static long count(DataSource db, String sql, String execution) throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement(sql)) {
            query.setString(1, execution);
            try (var row = query.executeQuery()) {
                row.next();
                return row.getLong(1);
            }
        }
    }

    private static void assertAdopted(DataSource db, UUID event, IcebergWorkerWriteReceipt receipt)
            throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT reservation,object_version,bytes,state FROM write_commit_reserved_objects WHERE issued_event=?
                """)) {
            query.setObject(1, event);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getObject("reservation", UUID.class)).isEqualTo(event);
                assertThat(row.getString("object_version")).isEqualTo(receipt.object().revision().versionId());
                assertThat(row.getLong("bytes")).isEqualTo(receipt.object().revision().sizeBytes());
                assertThat(row.getString("state")).isEqualTo("VERIFIED");
            }
        }
    }
}
