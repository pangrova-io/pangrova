package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.Constraint;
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
import org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class IcebergServingReadFixture {
    private IcebergServingReadFixture() {}

    private static JdbcManagedSourceCatalog authority(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first) {
        return new JdbcManagedSourceCatalog(db, first.declaration().deployment(), ignored -> first.owner(),
                new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(new JdbcCurrentDirectRoleReader()),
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

    static void verifyMaintenanceLease(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first)
            throws java.sql.SQLException {
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(first.plan().tenant(),
                new SchemaTableName("db", "docs"));
        var authority = authority(db, first);
        var run = new org.pangrova.connector.api.metadata.ConnectorMaintenanceRun(first.plan().controlTableId(),
                java.util.UUID.randomUUID(), "coordinator-maintenance", 2, "original-admission");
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
        long head = authority.retainedIcebergSnapshot(key, java.util.OptionalLong.empty()).orElseThrow().snapshot();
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

    static List<DataSplit> splits(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot) {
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
            assertThatThrownBy(() -> metadata.executeProcedure(session, "rewrite_manifests", Map.of("arg0", "db.docs")))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
            assertThatThrownBy(() -> metadata.executeProcedure(session, "compact", Map.of("arg0", "db.docs")))
                    .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("receipt-backed");
            var found = metadata.discoverRead(session, new SchemaTableName("db", "docs"));
            var selector = ((IcebergTableHandle) found.handle()).withSnapshotId(snapshot);
            var bound = found.binder().bind(session, selector, identity ->
                    assertThat(identity.orElseThrow().formatTableUuid()).isEqualTo(first.plan().tableUuid().toString()));
            metadata.validateReadBinding(session, bound);
            var splits = connector.getSplitManager().getBoundSplits(null, session, metadata, bound, null,
                    Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                var page = splits.getNextBatch(2).stream().map(CanonicalConnectorSplit::from).toList();
                assertThat(splits.isFinished()).isTrue();
                return page;
            } finally {
                splits.close();
            }
        } finally {
            connector.shutdown();
        }
    }
}
