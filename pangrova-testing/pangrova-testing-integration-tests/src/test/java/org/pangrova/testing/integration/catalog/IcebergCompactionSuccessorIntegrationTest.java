package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.coordinator.query.statement.WorkerCompactionSuccessor;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionCatalogs;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionQualification;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergCompactionRecoveryRetirement;
import org.pangrova.persistence.workflow.api.maintenance.IcebergCompactionRecoveryRetirement;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergCompactionSuccessor;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.postgresql.maintenance.JdbcCompactionWorkerAuthority;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionFinalizationArtifact;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
class IcebergCompactionSuccessorIntegrationTest {
    private static final Duration TTL = Duration.ofMinutes(5);
    private static final long MIB = 1024 * 1024;
    @TempDir Path directory;

    @Test
    void successorPublishesTheSameCompleteSdkInventoryOnce() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> {
            IcebergJdbcPublicationIntegrationTest.verifyRetainedBatches(db,
                    Files.createDirectory(directory.resolve("spool")), wire, 2);
            var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
            var resolved = new HashMap<>(catalog.sourceDeclaration().properties());
            resolved.put("native.storage.s3.access-key", "fixture");
            resolved.put("native.storage.s3.secret-key", "fixture");
            var plugins = new PluginConnectorHandleFactory(getClass().getClassLoader(), secret -> "fixture",
                    descriptor -> Optional.empty());
            try {
                var resources = new IcebergCompactionFinalizationFormat.MetadataResources(
                        Files.createDirectory(directory.resolve("metadata")), 2 * MIB, 4 * MIB, 4096, 4);
                var artifact = new IcebergCompactionFinalizationArtifact(plugins, resolved, resources);
                var request = originalRequest(db);
                var catalogs = new IcebergCompactionCatalogs(List.of(new IcebergCompactionQualification(
                        request.catalog(), request.tenant(), resources)),
                        new PostgresCatalogDeploymentRepository(db)::getCatalogDescriptor, plugins, secret -> "fixture",
                        (deployment, verifier) -> { throw new AssertionError("No new planning"); },
                        deployment -> { throw new AssertionError("No new Worker issuance"); });
                verify(db, artifact, catalogs, request);
            } finally {
                plugins.shutdown();
            }
        });
    }

    private static void verify(DataSource db, IcebergCompactionFinalizationArtifact artifact,
            IcebergCompactionCatalogs catalogs, CompactionPlanningRequest request) throws Exception {
        var run = request.run();
        var anchors = new JdbcExecutionAnchorStore(db);
        var previous = anchors.current(run.runId().toString()).orElseThrow();
        assertThat(anchors.yield(previous)).isTrue();
        var claim = anchors.claimExpired(previous.ownerId(), UUID.randomUUID().toString(), TTL, 256).stream()
                .filter(next -> previous.executionId().equals(next.executionId())).findFirst().orElseThrow();
        IcebergCompactionRecoveryRetirement retirement = new JdbcIcebergCompactionRecoveryRetirement(db);
        assertThat(retirement.awaitsPublication(claim)).isTrue();
        assertThat(retirement.confirmTerminal(claim)).isFalse();
        var leases = new JdbcDistributedLease(db);
        String key = "table-maintenance:" + run.tableId();
        assertThat(leases.release(key, run.holder(), run.epoch())).isTrue();
        var lease = leases.tryAcquire(key,
                "compaction-recovery:" + claim.fencingToken() + ":" + UUID.randomUUID(), TTL).orElseThrow();
        var stale = new JdbcIcebergCompactionSuccessor.Grant(previous, lease.holderId(), lease.epoch());
        assertThatThrownBy(() -> new JdbcIcebergCompactionSuccessor(db, request, stale, () -> {}, artifact)
                .reopen(JdbcCompactionWorkerAuthority::settleIcebergTail))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lost grants");
        var grant = new JdbcIcebergCompactionSuccessor.Grant(claim, lease.holderId(), lease.epoch());
        var changed = new CompactionPlanningRequest(run, request.key(), request.table(), request.budget(),
                request.catalog(), request.security().toBuilder().setPolicyContextHash("different").build(),
                request.deadlineEpochMs());
        assertThatThrownBy(() -> new JdbcIcebergCompactionSuccessor(db, changed, grant, () -> {}, artifact)
                .reopen(JdbcCompactionWorkerAuthority::settleIcebergTail))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("publication request changed");
        var successor = new JdbcIcebergCompactionSuccessor(db, request, grant, () -> {}, artifact);
        var original = successor.reopen(JdbcCompactionWorkerAuthority::settleIcebergTail);
        var pages = successor.settlements(original);
        var ready = artifact.prepare(successor.openIcebergCompactionFinalMetadata(original, pages), pages);
        // Loss after the SDK has prepared the original metadata, before the catalogue CAS.
        try (var ha = new HighAvailabilityCoordinationService(leases,
                new HighAvailabilityCoordinationService.CoordinationConfig(120_000, 30_000), anchors)) {
            ha.start(previous.ownerId());
            assertThat(anchors.yield(claim)).isTrue();
            var replacement = ha.claimExpiredExecutions(256).stream()
                    .filter(next -> claim.executionId().equals(next.executionId())).findFirst().orElseThrow();
            assertThatThrownBy(() -> successor.reopen(JdbcCompactionWorkerAuthority::settleIcebergTail))
                    .isInstanceOf(IllegalStateException.class);
            var mixed = new JdbcIcebergCompactionSuccessor.Grant(replacement, lease.holderId(), lease.epoch());
            assertThatThrownBy(() -> new JdbcIcebergCompactionSuccessor(db, request, mixed, () -> {}, artifact)
                    .reopen(JdbcCompactionWorkerAuthority::settleIcebergTail))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("lost grants");
            assertThat(leases.release(key, lease.holderId(), lease.epoch())).isTrue();
            var terminal = publish(db, request, catalogs, ha, leases);
            assertThat(terminal.versionAfter()).isEqualTo(ready.terminal().versionAfter());
            assertThat(terminal.details()).containsEntry("iceberg_snapshot_id",
                    Long.toString(ready.terminal().snapshotId()));
            assertThat(retirement.confirmTerminal(claim)).isFalse();
            assertThat(retirement.confirmTerminal(replacement)).isTrue();
            assertThat(ha.releaseDrainedRecoveryClaim(replacement, false)).isTrue();
            verifyDurableMembers(db, run.runId());
        }
    }

    private static void verifyDurableMembers(DataSource db, UUID run) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) AS outputs,
                       count(*) FILTER (WHERE iceberg_accepted_compaction_data_uuid(s.reservation)
                                              = n.format_table_uuid) AS resolved,
                       (SELECT count(*) FROM task_state_journal j WHERE j.query_id=?::text) AS transient_tasks
                FROM iceberg_compaction_admissions a
                JOIN iceberg_catalog_publications p ON p.fingerprint=a.fingerprint
                JOIN write_commit_reserved_objects n ON n.reservation=p.metadata_slot
                JOIN iceberg_catalog_publication_members m ON m.fingerprint=p.fingerprint
                JOIN write_commit_reserved_objects s ON s.reservation=m.reservation
                WHERE a.run_id=? AND s.format_table_uuid IS NULL
                """)) {
            query.setObject(1, run);
            query.setObject(2, run);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt("transient_tasks")).isZero();
                assertThat(rows.getInt("outputs")).isPositive();
                assertThat(rows.getInt("resolved")).isEqualTo(rows.getInt("outputs"));
            }
        }
    }

    private static org.pangrova.table.api.maintenance.TableMaintenanceRun publish(DataSource db,
            CompactionPlanningRequest request, IcebergCompactionCatalogs catalogs,
            HighAvailabilityCoordinationService ha, JdbcDistributedLease leases) {
        var history = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        var run = history.requireRun(request.run().runId());
        var target = new WorkerCompactionRunHost.Target(new JdbcTableControlStore(db).findById(run.tableId()).orElseThrow(),
                run.operation(), run.mode(), run.versionBefore(), request.table(), request.catalog(), request.security(),
                ignored -> { throw new AssertionError("No local compaction"); }, () -> {});
        var limits = new WorkerCompactionRunHost.Limits(request.budget(), TTL, 1, 2, Duration.ofSeconds(2),
                Duration.ofMillis(5));
        var policy = catalogs.policy(candidate -> Optional.of(limits), Optional.of(db));
        var authorities = new WorkerCompactionRunHost.Authorities(ha, leases, history, "fixture-maintenance");
        var recovery = new WorkerCompactionSuccessor(authorities, TTL, Clock.systemUTC());
        var result = recovery.publish(target, run, limits, policy, () -> {}).orElseThrow();
        var terminal = history.requireRun(run.runId());
        assertThat(result.run()).isEqualTo(terminal);
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        assertThat(terminal.details()).containsKey("iceberg_recovery_publication")
                .containsAllEntriesOf(run.details());
        assertThatThrownBy(() -> recovery.publish(target, run, limits, policy, () -> {}))
                .isInstanceOf(IllegalStateException.class);
        return terminal;
    }

    private static CompactionPlanningRequest originalRequest(DataSource db) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT page_content::text FROM compaction_pages WHERE page_ordinal=0
                """); var rows = query.executeQuery()) {
            assertThat(rows.next()).isTrue();
            var plan = CompactionPlanPageCodec.fromJson(rows.getString(1)).cursor().plan();
            var run = new JdbcTableControlMaintenanceStore(db).findRun(plan.run().runId()).orElseThrow();
            var tenant = run.details().get("maintenance_tenant");
            var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
            return new CompactionPlanningRequest(plan.run(), new SourceTableKey(tenant, new SchemaTableName("db", "docs")),
                    plan.table(), plan.budget(), CatalogExecutionBindingFactory.from(catalog),
                    SecurityContext.newBuilder().setTenantId(tenant).setPrincipal(run.actor()).build(),
                    Long.parseLong(run.details().get("compaction_deadline_ms")));
        }
    }
}
