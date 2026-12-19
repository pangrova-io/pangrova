package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;

import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class IcebergServingReadFixture {
    private IcebergServingReadFixture() {}

    private static JdbcManagedSourceCatalog authority(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first) {
        return new JdbcManagedSourceCatalog(db, first.declaration().deployment(), ignored -> first.owner(),
                new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
    }

    static void verifyUnpublishedRewriteLock(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first)
            throws java.sql.SQLException {
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(first.plan().tenant(),
                new SchemaTableName("db", "docs"));
        try (var competing = db.getConnection(); var publish = competing.prepareStatement(
                "SELECT table_id FROM table_control_registry WHERE table_id=? FOR SHARE NOWAIT")) {
            competing.setAutoCommit(false);
            publish.setObject(1, first.plan().controlTableId());
            assertThat(authority(db, first).runIcebergRewrite(key, () -> {
                assertThatThrownBy(publish::executeQuery).isInstanceOfSatisfying(java.sql.SQLException.class,
                        conflict -> assertThat(conflict.getSQLState()).isEqualTo("55P03"));
                return true;
            })).isTrue();
            competing.rollback();
            try (var released = publish.executeQuery()) {
                assertThat(released.next()).isTrue();
            }
        }
    }

    private static ConnectorMaintenanceRun startMaintenanceRun(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, String versionBefore)
            throws java.sql.SQLException {
        var key = new SourceTableKey(first.plan().tenant(), new SchemaTableName("db", "docs"));
        var run = new ConnectorMaintenanceRun(first.plan().controlTableId(),
                UUID.randomUUID(), "coordinator-maintenance", 2, versionBefore);
        var leaseKey = "table-maintenance:" + run.tableId();
        try (var c = db.getConnection();
             var insert = c.prepareStatement("""
                    INSERT INTO table_control_maintenance_run
                    (run_id,table_id,operation,mode,state,version_before,actor,started_at,details)
                    VALUES(?,?,'COMPACT','MANUAL','RUNNING',?,'owner',clock_timestamp(),
                        jsonb_build_object('lease_holder',?::text,'lease_epoch',?::text,'maintenance_tenant',?::text))
                    """);
             var lease = c.prepareStatement("""
                    INSERT INTO distributed_lease(lease_key,holder_id,epoch,acquired_at,expires_at)
                    VALUES(?,?,?,clock_timestamp(),clock_timestamp()+INTERVAL '10 minutes')
                    """)) {
            insert.setObject(1, run.runId());
            insert.setObject(2, run.tableId());
            insert.setString(3, run.versionBefore());
            insert.setString(4, run.holder());
            insert.setString(5, Long.toString(run.epoch()));
            insert.setString(6, key.tenant());
            insert.executeUpdate();
            lease.setString(1, leaseKey);
            lease.setString(2, run.holder());
            lease.setLong(3, run.epoch());
            lease.executeUpdate();
        }
        return run;
    }

    static void verifyMaintenanceLease(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first)
            throws java.sql.SQLException {
        var key = new SourceTableKey(first.plan().tenant(), new SchemaTableName("db", "docs"));
        var authority = authority(db, first);
        var run = startMaintenanceRun(db, first, "original-admission");
        var leaseKey = "table-maintenance:" + run.tableId();
        long head = authority.retainedIcebergSnapshot(key, OptionalLong.empty()).orElseThrow().snapshot();
        assertThat(authority.runControlledIcebergCompaction(key, "owner", run, () -> 0L,
                selected -> selected.snapshot())).isEqualTo(head);
        assertThatThrownBy(() -> authority.runControlledIcebergCompaction(key, "different", run, () -> 0L,
                selected -> { throw new AssertionError("Unadmitted actor reached compaction"); }))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> authority.runControlledIcebergCompaction(key, "owner", run, () -> 0L, selected -> {
            try (var c = db.getConnection(); var expire = c.prepareStatement(
                    "UPDATE distributed_lease SET expires_at=clock_timestamp() WHERE lease_key=?")) {
                expire.setString(1, leaseKey);
                assertThat(expire.executeUpdate()).isOne();
            } catch (java.sql.SQLException failure) {
                throw new AssertionError(failure);
            }
            return selected.snapshot();
        })).isInstanceOf(SecurityException.class).hasMessageContaining("lease expired");
    }

    static List<DataSplit> streamRetainedBatches(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, long snapshot) {
        return streamRetainedBatches(db, first, snapshot, true);
    }

    static List<DataSplit> streamRetainedBatches(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, long snapshot, boolean expectRemaining) {
        var host = authority(db, first);
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var properties = new HashMap<>(first.declaration().properties());
        properties.put("native.storage.s3.access-key", "fixture");
        properties.put("native.storage.s3.secret-key", "fixture");
        var connector = new IcebergConnectorFactory().create("lake", properties, context);
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("reader", "lake",
                    "db", "UTC", "en", Map.of(), first.plan().tenant(), "", "historical-read"));
            var metadata = connector.getMetadata(session);
            var found = metadata.discoverRead(session, new SchemaTableName("db", "docs"));
            var selector = ((IcebergTableHandle) found.handle()).withSnapshotId(snapshot);
            var bound = found.binder().bind(session, selector, identity ->
                    assertThat(identity.orElseThrow().formatTableUuid()).isEqualTo(first.plan().tableUuid().toString()));
            metadata.validateReadBinding(session, bound);
            var source = connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                assertThat(source.getNextBatch(1)).hasSize(1);
                if (expectRemaining) assertThat(source.isFinished()).isFalse();
            } finally {
                source.close();
            }
            assertThat(source.isFinished()).isTrue();
            var reopened = connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            var result = drain(reopened, 1);
            metadata.validateReadBinding(session, bound);
            return result;
        } finally {
            connector.shutdown();
        }
    }

    static String observeVersion(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first) {
        return observeVersion(db, first, Optional.empty());
    }

    static String observeVersion(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            Optional<ConnectorMaintenanceRun> noWork) {
        var host = authority(db, first);
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var properties = new HashMap<>(first.declaration().properties());
        String storage = "native.storage." + first.plan().provider().name().toLowerCase(java.util.Locale.ROOT);
        properties.put(storage + ".access-key", "fixture");
        properties.put(storage + ".secret-key", "fixture");
        var connector = new IcebergConnectorFactory().create("lake", properties, context);
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("owner", "lake",
                    "db", "UTC", "en", Map.of(), first.plan().tenant(), "", "maintenance-observation"));
            var metadata = connector.getMetadata(session);
            var handle = metadata.getTableHandle(session, new SchemaTableName("db", "docs"));
            assertThat(metadata.supportsQualifiedWorkerCompaction(session, handle)).isTrue();
            assertThat(metadata.requiresQualifiedWorkerCompaction(session, handle)).isFalse();
            noWork.ifPresent(run -> assertThat(metadata.executeCompaction(session, Map.of("arg0", "db.docs"), run))
                    .singleElement().satisfies(row -> {
                        assertThat(row.getLong("files_compacted")).isZero();
                        assertThat(row.getLong("files_produced")).isZero();
                    }));
            return metadata.observeVersion(session, handle).orElseThrow().token();
        } finally {
            connector.shutdown();
        }
    }

    static IcebergCompactionAdmission prepareCompactionAdmission(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, String versionBefore) throws java.sql.SQLException {
        var run = startMaintenanceRun(db, first, versionBefore);
        var key = new SourceTableKey(first.plan().tenant(), new SchemaTableName("db", "docs"));
        IcebergCompactionAdmission.Provider provider = authority(db, first);
        var admission = provider.prepareIcebergCompaction(key, "owner", run).orElseThrow();
        assertThat(provider.prepareIcebergCompaction(key, "owner", run)).contains(admission);
        assertThat(admission.run()).isEqualTo(run);
        assertThat(admission.plan().executionId()).isEqualTo(run.runId().toString());
        assertThat(admission.plan().fingerprint()).isNotEqualTo(first.plan().fingerprint());
        assertThat(admission.plan().controlTableId()).isEqualTo(first.plan().controlTableId());
        assertThat(admission.plan().scope()).isEqualTo(first.plan().scope());
        return admission;
    }

    static IcebergCompactionAdmission.Recorded admitCompactionAdmission(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCompactionAdmission original) {
        var key = new SourceTableKey(first.plan().tenant(), new SchemaTableName("db", "docs"));
        IcebergCompactionAdmission.Provider provider = authority(db, first);
        var recorded = provider.admitIcebergCompaction(key, original.principal(), original.run()).orElseThrow();
        assertThat(recorded.admission()).isEqualTo(original);
        assertThat(provider.admitIcebergCompaction(key, original.principal(), original.run())).contains(recorded);
        return recorded;
    }

    static List<DataSplit> splits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot) {
        return splits(db, first, snapshot, true);
    }

    static List<DataSplit> splits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot, boolean verifyUnqualifiedRewrites) {
        var catalog = first.declaration();
        var host = authority(db, first);
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var properties = new HashMap<>(catalog.properties());
        properties.put("native.storage.s3.access-key", "fixture");
        properties.put("native.storage.s3.secret-key", "fixture");
        var connector = new IcebergConnectorFactory().create("lake", properties, context);
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("reader", "lake",
                    "db", "UTC", "en", Map.of(), first.plan().tenant(), "", "historical-read"));
            var metadata = connector.getMetadata(session);
            if (verifyUnqualifiedRewrites) {
                var name = new SchemaTableName("db", "docs");
                var current = metadata.getTableHandle(session, name);
                var identity = metadata.getTableIdentity(session, current).orElseThrow();
                assertThat(metadata.currentCompactionIdentity(session, name, identity.format(),
                        identity.formatTableUuid(), identity.location())).contains(identity);
                assertThat(metadata.supportsQualifiedWorkerCompaction(session, current)).isTrue();
                assertThat(metadata.requiresQualifiedWorkerCompaction(session, current)).isFalse();
                assertThatThrownBy(() -> metadata.executeProcedure(session, "rewrite_manifests",
                        Map.of("arg0", "db.docs")))
                        .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
                assertThatThrownBy(() -> metadata.executeProcedure(session, "compact", Map.of("arg0", "db.docs")))
                        .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
            }
            var found = metadata.discoverRead(session, new SchemaTableName("db", "docs"));
            assertThat(found.handle().capabilities()).isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
            assertThat(metadata.getTableCapabilities(session, found.handle()))
                    .isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
            var selector = ((IcebergTableHandle) found.handle()).withSnapshotId(snapshot);
            assertThat(selector.capabilities()).isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
            var bound = found.binder().bind(session, selector, identity ->
                    assertThat(identity.orElseThrow().formatTableUuid()).isEqualTo(first.plan().tableUuid().toString()));
            metadata.validateReadBinding(session, bound);
            assertThat(bound.handle().capabilities()).isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
            var indexing = metadata.getIndexSupport().orElseThrow();
            assertThat(indexing.selectedScalarFiles(bound)).isEmpty();
            assertThat(indexing.getSnapshotAwareMetadata("db", "docs")).isEmpty();
            var materializations = connector.getMaterializationSourceProvider().orElseThrow();
            assertThat(materializations.capabilities(new SourceRef("iceberg", "lake", "db", "docs"))
                    .snapshotPin()).isFalse();
            verifyDatasetOwners(db, metadata, session, snapshot, bound.schemaIdentity().orElseThrow().tableIdentity(),
                    first.plan().fingerprint());
            if (!verifyUnqualifiedRewrites) verifyOrdinaryLifecycle(metadata, session, materializations);
            var splits = connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            return drain(splits, 2);
        } finally {
            connector.shutdown();
        }
    }

    /** Reopen the accepted exact metadata independently; this does not acquire a Dataset read owner. */
    static List<DataSplit> acceptedRetainedSplits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot) {
        var host = authority(db, first);
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("reader", "lake",
                "db", "UTC", "en", Map.of(), first.plan().tenant(), "", "retained-metadata"));
        var observed = new java.util.ArrayList<List<DataSplit>>();
        for (int attempt = 0; attempt < 2; attempt++) {
            var connector = new IcebergConnectorFactory().create("lake", first.declaration().properties(), context);
            try {
                var metadata = connector.getMetadata(session);
                var bound = retainedSelection(metadata, session, snapshot);
                assertThat(bound.handle().capabilities()).isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
                observed.add(drain(connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                        Constraint.EMPTY, SplitPlanningBudget.standard()), 2));
            } finally {
                connector.shutdown();
            }
        }
        assertThat(observed.get(1)).isEqualTo(observed.get(0));
        return observed.get(0);
    }

    private static org.pangrova.connector.api.metadata.table.ConnectorReadSelection retainedSelection(
            ConnectorMetadata metadata, ConnectorSession session, long snapshot) {
        var found = metadata.discoverRead(session, new SchemaTableName("db", "docs"));
        var selector = ((IcebergTableHandle) found.handle()).withSnapshotId(snapshot);
        var bound = found.binder().bind(session, selector, ignored -> {});
        metadata.validateReadBinding(session, bound);
        return bound;
    }

    private static List<DataSplit> drain(org.pangrova.connector.api.metadata.ConnectorSplitSource source,
            int batchSize) {
        var result = new java.util.ArrayList<DataSplit>();
        try {
            while (!source.isFinished()) {
                var batch = source.getNextBatch(batchSize);
                assertThat(batch.size()).isLessThanOrEqualTo(batchSize);
                batch.forEach(split -> result.add(CanonicalConnectorSplit.from(split)));
            }
        } finally {
            source.close();
        }
        return List.copyOf(result);
    }

    private static void verifyDatasetOwners(DataSource db, ConnectorMetadata metadata, ConnectorSession session,
            long snapshot, org.pangrova.connector.api.metadata.table.TableIdentity identity, String fingerprint) {
        var ordinary = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        var pins = metadata.getDatasetSourceHoldPinProvider(session).orElseThrow();
        String token = Long.toString(snapshot);
        var first = SnapshotPinOwner.forTrainingDataset("1".repeat(64));
        var second = SnapshotPinOwner.forTrainingDataset("2".repeat(64));
        var uncertain = SnapshotPinOwner.forTrainingDataset("3".repeat(64));
        assertThatThrownBy(() -> ordinary.pinRetainedSnapshot("lake", "db", "docs", token, first, identity))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
        pins.pinRetainedSnapshot("lake", "db", "docs", token, first, identity);
        pins.pinRetainedSnapshot("lake", "db", "docs", token, first, identity); // idempotent retry
        pins.pinRetainedSnapshot("lake", "db", "docs", token, second, identity);
        pins.validateRetainedSnapshot("lake", "db", "docs", token, first, identity);
        pins.validateRetainedSnapshot("lake", "db", "docs", token, second, identity);
        assertThatThrownBy(() -> ordinary.validateRetainedSnapshot("lake", "db", "docs", token, first, identity))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
        assertThatThrownBy(() -> ordinary.unpinRetainedSnapshot("lake", "db", "docs", token, first, identity))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
        assertThat(ordinary.revokeUnconfirmedRetainedSnapshot("lake", "db", "docs", token, first, identity))
                .isFalse();
        pins.validateRetainedSnapshot("lake", "db", "docs", token, first, identity);
        pins.unpinRetainedSnapshot("lake", "db", "docs", token, first, identity);
        pins.unpinRetainedSnapshot("lake", "db", "docs", token, first, identity);
        pins.validateRetainedSnapshot("lake", "db", "docs", token, second, identity);
        assertThat(pins.revokeUnconfirmedRetainedSnapshot("lake", "db", "docs", token, second, identity))
                .isTrue();
        assertThat(pins.revokeUnconfirmedRetainedSnapshot("lake", "db", "docs", token, second, identity))
                .isTrue();
        // The independent generated-value owner can use the ordinary retained SPI on this
        // already accepted publication. The old Dataset still requires its own qualification.
        var generated = SnapshotPinOwner.forGeneratedValueGeneration("4".repeat(64));
        ordinary.pinRetainedSnapshot("lake", "db", "docs", token, generated, identity);
        ordinary.validateRetainedSnapshot("lake", "db", "docs", token, generated, identity);
        ordinary.unpinRetainedSnapshot("lake", "db", "docs", token, generated, identity);
        ordinary.unpinRetainedSnapshot("lake", "db", "docs", token, generated, identity);
        // The callers share historical membership but have distinct terminal owner records.
        assertThatThrownBy(() -> pins.pinRetainedSnapshot("lake", "db", "docs", token, first, identity))
                .hasMessageContaining("terminally revoked");
        // A possibly lost historical ordinary SDK acquisition is not declared released merely by
        // the absence of a host owner; the only proven effect is a terminal new-owner tombstone.
        assertThat(pins.revokeUnconfirmedRetainedSnapshot("lake", "db", "docs", token, uncertain, identity))
                .isFalse();
        assertThat(pins.revokeUnconfirmedRetainedSnapshot("lake", "db", "docs", token, uncertain, identity))
                .isFalse();
        assertThatThrownBy(() -> pins.pinRetainedSnapshot("lake", "db", "docs", token, uncertain, identity))
                .hasMessageContaining("terminally revoked");
        try (var connection = db.getConnection(); var owners = connection.prepareStatement("""
                SELECT fingerprint,acquired,revoked_at IS NOT NULL FROM iceberg_retained_publication_owners
                WHERE tenant_id=? AND owner_id IN (?,?,?,?) ORDER BY owner_id
                """)) {
            owners.setString(1, session.getProperties().get("tenant_id"));
            owners.setString(2, first.id());
            owners.setString(3, second.id());
            owners.setString(4, uncertain.id());
            owners.setString(5, generated.id());
            try (var rows = owners.executeQuery()) {
                for (boolean acquired : List.of(true, true, true, false)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo(fingerprint);
                    assertThat(rows.getBoolean(2)).isEqualTo(acquired);
                    assertThat(rows.getBoolean(3)).isTrue();
                }
                assertThat(rows.next()).isFalse();
            }
        } catch (java.sql.SQLException failure) {
            throw new AssertionError("Cannot verify original Iceberg retained source owner records", failure);
        }
    }

    private static void verifyOrdinaryLifecycle(ConnectorMetadata metadata, ConnectorSession session,
            org.pangrova.connector.api.materialization.SourceProvider materializations) {
        var name = new SchemaTableName("db", "ordinary");
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        var table = ((IcebergMetadata) metadata).catalog().createTable(
                TableIdentifier.of(name.schema(), name.table()), schema);
        var row = GenericRecord.create(schema);
        row.setField("id", 42L);
        try {
            var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/ordinary.parquet"))
                    .schema(schema).withSpec(PartitionSpec.unpartitioned())
                    .createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        var handle = metadata.getTableHandle(session, name);
        assertThat(handle.capabilities()).isEqualTo(IcebergTableHandle.CAPABILITIES);
        String snapshot = Long.toString(table.currentSnapshot().snapshotId());
        var index = metadata.getIndexSupport().orElseThrow();
        assertThat(index.getSnapshotAwareMetadata(name.schema(), name.table()).orElseThrow()
                .currentSnapshotFiles().orElseThrow().files()).hasSize(1);
        var pin = index.getSnapshotPinProvider().orElseThrow();
        var indexOwner = new SnapshotPinOwner("ordinary-index", 1, "first");
        pin.pinSnapshot("lake", name.schema(), name.table(), snapshot, indexOwner);
        pin.validateSnapshotPin("lake", name.schema(), name.table(), snapshot, indexOwner);
        pin.unpinSnapshot("lake", name.schema(), name.table(), snapshot, indexOwner);
        var datasetPins = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        var datasetOwner = SnapshotPinOwner.forTrainingDataset("a".repeat(64));
        var identity = metadata.getTableIdentity(session, handle).orElseThrow();
        datasetPins.pinRetainedSnapshot("lake", name.schema(), name.table(), snapshot, datasetOwner, identity);
        datasetPins.validateRetainedSnapshot("lake", name.schema(), name.table(), snapshot, datasetOwner, identity);
        var generatedOwner = SnapshotPinOwner.forGeneratedValueGeneration("b".repeat(64));
        datasetPins.pinRetainedSnapshot("lake", name.schema(), name.table(), snapshot, generatedOwner, identity);
        datasetPins.unpinRetainedSnapshot("lake", name.schema(), name.table(), snapshot, datasetOwner, identity);
        datasetPins.validateRetainedSnapshot("lake", name.schema(), name.table(), snapshot, generatedOwner, identity);
        datasetPins.unpinRetainedSnapshot("lake", name.schema(), name.table(), snapshot, generatedOwner, identity);
        var source = new SourceRef("iceberg", "lake", name.schema(), name.table());
        assertThat(materializations.capabilities(source).snapshotPin()).isTrue();
        var tenant = session.getProperties().get("tenant_id");
        var described = materializations.describe(source, tenant, snapshot, "ordinary-policy");
        var held = materializations.pin(source, tenant, described, "ordinary-materialization");
        materializations.unpin(held);
        assertThat(metadata.getTableCapabilities(session, handle)).isEqualTo(IcebergTableHandle.CAPABILITIES);
    }
}
