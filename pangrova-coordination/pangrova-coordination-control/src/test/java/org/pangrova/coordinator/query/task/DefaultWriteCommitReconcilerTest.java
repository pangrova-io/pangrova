package org.pangrova.coordinator.query.task;

import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies recovery uses the exact Worker binding, never live-table reconstruction.
 */
class DefaultWriteCommitReconcilerTest extends org.pangrova.testing.testkit.ContainerTestBase {
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory;

    private static final String CATALOG = "iceberg";
    private static final String TABLE = "sales.orders";

    private static ConnectorCatalogHandle catalog(RecordingMetadata metadata) {
        return catalog(metadata, "catalog-incarnation-1");
    }

    private static ConnectorCatalogHandle catalog(
            RecordingMetadata metadata, String incarnation) {
        CatalogDescriptor descriptor = new CatalogDescriptor(
                CATALOG, CatalogType.CONNECTOR, "test-connector", CatalogState.ACTIVE,
                Map.of(), "", Set.of(), incarnation, 1L);
        return new ConnectorCatalogHandle(descriptor, new Connector() {
            @Override public ConnectorMetadata getMetadata(ConnectorSession session) {
                metadata.metadataReads.incrementAndGet();
                return metadata;
            }
            @Override public ConnectorSplitManager getSplitManager() {
                throw new UnsupportedOperationException("not used by recovery");
            }
            @Override public ConnectorPageSourceProvider getPageSourceProvider() {
                throw new UnsupportedOperationException("not used by recovery");
            }
            @Override public ConnectorOutputHandleCodec getOutputHandleCodec() {
                if (metadata.codecUnavailable) {
                    throw new UnsupportedOperationException("codec unavailable");
                }
                return new TestOutputCodec(metadata.decodeCount, metadata.encodeCount);
            }
        });
    }

    private static WriteCommitEntry pending(String tableName, List<byte[]> fragments, String writeMode) {
        return pending(tableName, fragments, writeMode, null);
    }

    private static WriteCommitEntry pending(String tableName, List<byte[]> fragments, String writeMode,
            CdcSourceCommitIdentity cdcSource) {
        return pending(tableName, fragments, writeMode, cdcSource, false);
    }

    private static WriteCommitEntry pending(String tableName, List<byte[]> fragments, String writeMode,
            CdcSourceCommitIdentity cdcSource, boolean originalSdk) {
        byte[] binding = ConnectorWriteBindingFactory.create(
                catalog(new RecordingMetadata()),
                new TestOutputHandle(new SchemaTableName("sales", "orders"), writeMode, false, originalSdk))
                .toByteArray();
        String fingerprint = WriteCommitFingerprint.compute(
                new org.pangrova.persistence.query.api.commit.WriteCommitFingerprint.Intent(
                        "q1",
                        "tenant-a",
                        CATALOG,
                        tableName,
                        writeMode,
                        37L,
                        binding,
                        "alice",
                        org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures.receipt(), null, cdcSource),
                fragments);
        return new WriteCommitEntry(
                "q1",
                CATALOG,
                tableName,
                WriteCommitState.PENDING,
                System.currentTimeMillis(),
                fragments,
                writeMode,
                fingerprint,
                "tenant-a",
                "alice",
                org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures.receipt(),
                37L,
                binding,
                fingerprint,
                null,
                null,
                0L,
                null, null, cdcSource);
    }

    @Test
    void quarantinesLegacyCdcMutationOnAConnectorWithoutAnOrderedSink() {
        var metadata = new RecordingMetadata();
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), ignored -> catalog(metadata));
        var source = new CdcSourceCommitIdentity("orders", "checkpoint-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 11)), Optional.empty(), Optional.empty(), Optional.empty());

        var outcome = reconciler.reconcile(pending(TABLE, List.of(new byte[]{1}), "MERGE", source), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(metadata.decodeCount.get()).isZero();
        assertThat(metadata.finishCount.get()).isZero();
    }

    @Test
    void originalCdcRecoveryUsesTheExplicitFormatRole() {
        var metadata = new RecordingMetadata();
        metadata.orderedCdc = true;
        var source = new CdcSourceCommitIdentity("orders", "checkpoint-1",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 11)), Optional.empty(),
                Optional.empty(), Optional.of(new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "fixture")));
        var entry = pending(TABLE, List.of(new byte[]{1}), "MERGE", source, true);
        var mdCatalog = catalog(metadata);
        var calls = new AtomicInteger();
        var role = new org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime() {
            @Override public boolean qualifies(CatalogDescriptor descriptor, String tenant) {
                return descriptor.equals(mdCatalog.getDescriptor()) && tenant.equals(entry.tenantId());
            }
            @Override public boolean supportsCdcRecovery(CatalogDescriptor descriptor,
                    ConnectorOutputTableHandle handle, WriteCommitEntry actual) {
                return handle.requiresOriginalSdkPublication() && actual.equals(entry);
            }
            @Override public WriteRecoveryOutcome recover(CatalogDescriptor descriptor,
                    ConnectorOutputTableHandle handle, WriteCommitEntry actual, long token) {
                assertThat(actual).isEqualTo(entry);
                assertThat(token).isEqualTo(19L);
                calls.incrementAndGet();
                return WriteRecoveryOutcome.COMMITTED;
            }
            @Override public org.pangrova.execution.authority.OriginalSdkWritePlan prepare(
                    org.pangrova.execution.api.ownership.ExecutionAnchor owner, String tenant,
                    CatalogDescriptor descriptor, ConnectorOutputTableHandle handle,
                    org.pangrova.protocol.v2.WriteOutputBinding output) {
                throw new UnsupportedOperationException("Not a recovery operation");
            }
            @Override public org.pangrova.connector.api.write.CommittedWrite commit(
                    org.pangrova.execution.api.ownership.ExecutionAnchor owner, CatalogDescriptor descriptor,
                    ConnectorOutputTableHandle handle, WriteCommitEntry actual) {
                throw new UnsupportedOperationException("Not a recovery operation");
            }
            @Override public void create(CatalogDescriptor descriptor,
                    org.pangrova.query.dispatch.StatementExecutionContext context) {
                throw new UnsupportedOperationException("Not a recovery operation");
            }
        };
        var composite = new org.pangrova.coordinator.query.task.write.CompositeOriginalSdkWriteRuntime(List.of(role));
        var reconciler = new DefaultWriteCommitReconciler(new InMemoryWriteCommitJournal(), ignored -> mdCatalog,
                Optional.of(composite));
        assertThat(reconciler.reconcile(entry, 19L)).isEqualTo(WriteRecoveryOutcome.COMMITTED);
        assertThat(calls).hasValue(1);
        assertThat(metadata.finishCount).hasValue(0);
    }

    @Test
    void rehydratesAndReDrivesCommit() {
        RecordingMetadata md = new RecordingMetadata();
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> catalog(md));

        var outcome = reconciler.reconcile(pending(TABLE, List.of("frag".getBytes()), "INSERT"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.COMMITTED);
        assertThat(md.decodeCount.get()).as("exact handle decoded").isEqualTo(1);
        assertThat(md.encodeCount.get()).as("one canonical binding verification").isEqualTo(1);
        assertThat(md.finishCount.get()).as("commit re-driven (idempotent)").isEqualTo(1);
        assertThat(md.lastFragments).as("original worker fragments replayed").hasSize(1);
        assertThat(md.lastTable).isEqualTo(new SchemaTableName("sales", "orders"));
        assertThat(md.lastWriteMode).isEqualTo("INSERT");
    }

    @Test
    void connectorCannotRehydrateQuarantined() {
        RecordingMetadata md = new RecordingMetadata();
        md.codecUnavailable = true;
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> catalog(md));

        var outcome = reconciler.reconcile(pending(TABLE, List.of("f".getBytes()), "INSERT"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(md.finishCount.get()).as("must not commit when codec unavailable").isZero();
    }

    @Test
    void tableGoneWithoutDurableAbortReceiptIsQuarantined() {
        RecordingMetadata md = new RecordingMetadata();
        md.tableGone = true;
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> catalog(md));

        var outcome = reconciler.reconcile(pending(TABLE, List.of("f".getBytes()), "DELETE"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(md.finishCount.get()).isZero();
        assertThat(md.decodeCount.get()).as("abort reuses the verified handle").isEqualTo(1);
        assertThat(md.metadataReads.get()).as("abort uses the same catalog authority").isEqualTo(1);
    }

    @Test
    void gatedMissingTableAbortsOnlyWhenPublicationNeverStarted() {
        for (boolean started : List.of(false, true)) {
            var journal = new InMemoryWriteCommitJournal();
            var intent = pending(TABLE, List.of(new byte[]{1}), "INSERT");
            journal.recordIntent(intent);
            if (started) {
                assertThat(journal.tryBeginPublication(intent, 17L)).isTrue();
            }
            var metadata = new RecordingMetadata();
            metadata.tableGone = true;
            metadata.gatedPublication = true;
            var reconciler = new DefaultWriteCommitReconciler(journal, name -> catalog(metadata));

            assertThat(reconciler.reconcile(intent, 31L)).isEqualTo(
                    started ? WriteRecoveryOutcome.QUARANTINED : WriteRecoveryOutcome.ABORTED);
            assertThat(journal.getEntry(intent.queryId()).orElseThrow().state()).isEqualTo(
                    started ? WriteCommitState.PENDING : WriteCommitState.ABORTED);
            assertThat(metadata.finishCount.get()).isZero();
        }
    }

    @Test
    void emptyOverwriteIsReplayedBecauseTruncateHasNoFragments() {
        RecordingMetadata md = new RecordingMetadata();
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> catalog(md));

        var outcome = reconciler.reconcile(pending(TABLE, List.of(), "OVERWRITE"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.COMMITTED);
        assertThat(md.decodeCount.get()).isEqualTo(1);
        assertThat(md.finishCount.get()).isEqualTo(1);
    }

    @Test
    void legacyUnparseableIdentityQuarantined() {
        RecordingMetadata md = new RecordingMetadata();
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> catalog(md));

        // A legacy lossy handle.toString() cannot be reconstructed -> safe quarantine.
        var outcome = reconciler.reconcile(
                pending("IcebergOutputTableHandle[schemaName=x]", List.of("f".getBytes()), "INSERT"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(md.decodeCount.get()).isZero();
    }

    @Test
    void unknownCatalogQuarantined() {
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), c -> null);

        var outcome = reconciler.reconcile(pending(TABLE, List.of("f".getBytes()), "INSERT"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
    }

    @Test
    void sameNameNewCatalogIncarnationIsQuarantinedBeforeCommit() {
        RecordingMetadata md = new RecordingMetadata();
        var reconciler = new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(),
                c -> catalog(md, "catalog-incarnation-2"));

        var outcome = reconciler.reconcile(
                pending(TABLE, List.of("old-fragment".getBytes()), "INSERT"), 0L);

        assertThat(outcome).isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(md.decodeCount.get()).isZero();
        assertThat(md.finishCount.get()).isZero();
    }

    @Test
    void nativeAllocationUsesTheSameExactDecoderForNormalCommitAndRecovery() throws Exception {
        var execution = org.pangrova.connector.lance.LanceManagedSourceTestExecution.append(directory);
        var accepted = execution.accept();
        var actual = actualCatalog(execution);
        var intent = execution.intent();
        var output = execution.output();
        var binding = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(intent.writeOutputBinding());
        assertThat(binding.hasLance()).isTrue();
        assertThat(binding.getLance().hasBaseSnapshot()).isTrue();
        var decoded = DefaultWriteCommitReconciler.decodeExactHandle(intent, output.targetTable().orElseThrow(), actual);
        assertThat(decoded).usingRecursiveComparison().isEqualTo(output);
        assertThat(actual.getOutputHandleCodec().serialize(decoded)).isEqualTo(actual.getOutputHandleCodec().serialize(output));
        assertThat(new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), ignored -> actual).reconcile(intent, 0L))
                .isEqualTo(WriteRecoveryOutcome.COMMITTED);
        assertThat(execution.intent().state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(execution.intent().publication().publishedVersion()).isEqualTo(accepted.getVersion());
        assertThat(execution.intent().publication().manifestSha256()).isEqualTo(accepted.getManifestSha256().getDigest().toByteArray());
    }

    @Test
    void nativeBindingCannotSubstituteAllocationEvenWhenJournalFingerprintMatches() throws Exception {
        var execution = org.pangrova.connector.lance.LanceManagedSourceTestExecution.append(directory);
        var actual = actualCatalog(execution);
        var entry = execution.intent();
        var canonical = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding());
        var changed = canonical.toBuilder().setLance(canonical.getLance().toBuilder()
                .setDatasetUri("file:///warehouse/another-table")).build();
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(entry.queryId(), entry.tenantId(),
                entry.catalogName(), entry.tableName(), entry.writeMode(), entry.baseSnapshotId(), changed.toByteArray(),
                entry.principal(), entry.authorizationReceipt(), null), entry.fragments());
        var forged = new WriteCommitEntry(entry.queryId(), entry.catalogName(), entry.tableName(), entry.state(), entry.timestampMs(),
                entry.fragments(), entry.writeMode(), fingerprint, entry.tenantId(), entry.principal(), entry.authorizationReceipt(),
                entry.baseSnapshotId(), changed.toByteArray(), fingerprint, entry.ownerId(), entry.ownerIncarnation(), entry.executionFencingToken(), null, null, null);
        assertThat(new DefaultWriteCommitReconciler(
                new InMemoryWriteCommitJournal(), ignored -> actual).reconcile(forged, 0L))
                .isEqualTo(WriteRecoveryOutcome.QUARANTINED);
        assertThat(execution.intent().state()).isEqualTo(WriteCommitState.PENDING);
        assertThat(execution.intent().publication()).isNull();
        execution.accept();
    }

    @Test
    void originalPositiveVersionNativeAppendWithoutAcceptedBaseIsRejected() {
        var metadata = new RecordingMetadata();
        var output = new TestOutputHandle(new SchemaTableName("sales", "orders"), "INSERT", true);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> ConnectorWriteBindingFactory.create(catalog(metadata), output))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(metadata.finishCount).hasValue(0);
    }

    private ConnectorCatalogHandle actualCatalog(org.pangrova.connector.lance.LanceManagedSourceTestExecution execution) throws Exception {
        var properties = new java.util.Properties();
        try (var input = java.nio.file.Files.newInputStream(execution.databaseConnectionFile(
                directory.resolve("reconciler-database.properties")))) {
            properties.load(input);
        }
        var dataSource = new org.postgresql.ds.PGSimpleDataSource();
        dataSource.setURL(properties.getProperty("url"));
        dataSource.setUser(properties.getProperty("user"));
        dataSource.setPassword(properties.getProperty("password"));
        var descriptor = new org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository(dataSource)
                .getCatalogDescriptor(execution.catalog().getCatalogName()).orElseThrow();
        return new ConnectorCatalogHandle(descriptor, execution.connector());
    }

    // --- test doubles ---

    /** A table-gone signal can request a barrier; its class name cannot establish durable ABORTED truth. */
    private static final class NoSuchTableException extends RuntimeException {
        NoSuchTableException() {
            super("table does not exist");
        }
    }

    private static final class RecordingMetadata implements ConnectorMetadata {
        final AtomicInteger metadataReads = new AtomicInteger();
        final AtomicInteger encodeCount = new AtomicInteger();
        final AtomicInteger decodeCount = new AtomicInteger();
        final AtomicInteger finishCount = new AtomicInteger();
        volatile boolean codecUnavailable = false;
        volatile boolean tableGone = false;
        boolean gatedPublication;
        boolean orderedCdc;
        volatile List<byte[]> lastFragments;
        volatile SchemaTableName lastTable;
        volatile String lastWriteMode;

        @Override public boolean supportsCdcMutations() { return orderedCdc; }

        @Override
        public boolean requiresPublicationClaim() {
            return gatedPublication;
        }

        @Override
        public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(ConnectorSession session,
                ConnectorOutputTableHandle outputHandle, List<byte[]> fragments,
                org.pangrova.connector.api.commit.DistributedWriteCommitContext context) {
            if (tableGone) {
                throw new NoSuchTableException();
            }
            finishCount.incrementAndGet();
            lastFragments = fragments;
            lastTable = outputHandle.targetTable().orElseThrow();
            lastWriteMode = outputHandle.writeMode();
            assertThat(context.baseSnapshotId()).isEqualTo(37L);
            assertThat(session.getProperties()).containsEntry("tenant_id", "tenant-a");
            return org.pangrova.connector.api.write.CommittedWrite.unproven();
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of();
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
            return List.of();
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            throw new SchemaNotFoundException(schemaName);
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
            return null;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            return null;
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
            return TableStatistics.UNKNOWN;
        }
    }

    private record TestOutputHandle(SchemaTableName table, String mode, boolean nativeOutput, boolean originalSdk)
            implements ConnectorOutputTableHandle {
        TestOutputHandle(SchemaTableName table, String mode, boolean nativeOutput) {
            this(table, mode, nativeOutput, false);
        }

        @Override public boolean requiresOriginalSdkPublication() { return originalSdk; }

        @Override
        public Optional<SchemaTableName> targetTable() {
            return Optional.of(table);
        }

        @Override
        public String writeMode() {
            return mode;
        }

        @Override
        public OptionalLong writeBaseSnapshotId() {
            return OptionalLong.of(37L);
        }

        @Override
        public Optional<org.pangrova.connector.api.metadata.NativeWriteAllocation> nativeWriteAllocation() {
            return nativeOutput ? Optional.of(new org.pangrova.connector.api.metadata.NativeWriteAllocation(
                    "file:///warehouse/orders", org.pangrova.connector.api.enums.NativeWriteOperation.APPEND,
                    37L, new byte[32], "write-1", "transactions/write-1", "generation-1", List.of("id")))
                    : Optional.empty();
        }
    }

    private record TestOutputCodec(AtomicInteger decoded, AtomicInteger encoded) implements ConnectorOutputHandleCodec {
        @Override public String typeUrl() { return "test/output"; }
        @Override public int codecVersion() { return 1; }
        @Override public byte[] serialize(ConnectorOutputTableHandle handle) {
            TestOutputHandle value = (TestOutputHandle) handle;
            encoded.incrementAndGet();
            return (value.table() + "\n" + value.mode() + "\n" + value.nativeOutput() + "\n" + value.originalSdk())
                    .getBytes(StandardCharsets.UTF_8);
        }
        @Override public ConnectorOutputTableHandle deserialize(int version, byte[] payload) {
            if (version != codecVersion()) {
                throw new IllegalArgumentException("unsupported codec version");
            }
            String[] parts = new String(payload, StandardCharsets.UTF_8).split("\n", -1);
            if (parts.length != 4 || !TABLE.equals(parts[0])
                    || (!parts[2].equals("true") && !parts[2].equals("false"))
                    || (!parts[3].equals("true") && !parts[3].equals("false"))) {
                throw new IllegalArgumentException("invalid test output handle");
            }
            decoded.incrementAndGet();
            return new TestOutputHandle(new SchemaTableName("sales", "orders"), parts[1],
                    Boolean.parseBoolean(parts[2]), Boolean.parseBoolean(parts[3]));
        }
        @Override public List<String> writeColumnNames(ConnectorOutputTableHandle handle) {
            return List.of("id");
        }
    }
}
