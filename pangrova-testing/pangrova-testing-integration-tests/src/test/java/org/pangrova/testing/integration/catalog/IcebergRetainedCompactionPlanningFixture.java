package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.query.statement.WorkerCompactionPlanningLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.coordinator.query.statement.CompactionPlanPreparation;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionFinalizationArtifact;
import org.pangrova.server.coordinator.bootstrap.IcebergOriginalStageGroups;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.observation.TableVersionObservation;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual retained SDK planner with the original admitted host, no Worker issuance or publication. */
final class IcebergRetainedCompactionPlanningFixture {
    private static final long MIB = 1024 * 1024;
    private static final long IO_BYTES = 4 * MIB;
    private static final long WORKING_BYTES = 2 * IO_BYTES;
    private static final int GROUP_FILES = 2;
    private static final int PAGE_GROUPS = 4;
    private static final CompactionPlan.Budget BUDGET = new CompactionPlan.Budget(PAGE_GROUPS,
            512 * 1024, GROUP_FILES, IO_BYTES, WORKING_BYTES, GROUP_FILES, IO_BYTES);

    private IcebergRetainedCompactionPlanningFixture() {}

    static Optional<IcebergRetainedCompactionWorkerFixture.FinalRun> verify(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, S3SdkWireFixture.Session wire,
            int expectedFiles, Optional<ActualNativeTaskFixture> nativeRuntime, Optional<Path> finalSpool)
            throws Exception {
        try (var inventory = ConnectorPluginInventory.open(
                IcebergRetainedCompactionPlanningFixture.class.getClassLoader(), ConnectorRole.COORDINATOR,
                Optional.empty())) {
            return verifyWithArtifact(db, first, retained, wire, expectedFiles, nativeRuntime, finalSpool, inventory);
        }
    }

    private static Optional<IcebergRetainedCompactionWorkerFixture.FinalRun> verifyWithArtifact(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCatalogPublication.Retained retained,
            S3SdkWireFixture.Session wire, int expectedFiles, Optional<ActualNativeTaskFixture> nativeRuntime,
            Optional<Path> finalSpool, ConnectorPluginInventory inventory) throws Exception {
        var resolved = new HashMap<>(first.declaration().properties());
        resolved.put("native.storage.s3.access-key", "fixture");
        resolved.put("native.storage.s3.secret-key", "fixture");
        var finalArtifact = finalSpool.map(spool -> new IcebergCompactionFinalizationArtifact(inventory, resolved,
                new IcebergCompactionFinalizationFormat.MetadataResources(spool, 2 * MIB, 4 * MIB, 4096, 4)));
        var context = planningSource(db, first, retained, finalArtifact);
        var source = context.source();
        var lookups = Collections.synchronizedList(new ArrayList<String>());
        var host = ConnectorServiceLease.captureHostContext();
        var counted = new IcebergCompactionAdmission.PlanningSource(source.original(), source.declaration(),
                source.request(), host.callback(source.requireActive()), uri -> host.call(() -> {
                    lookups.add(uri);
                    return source.members().require(uri);
                }));
        var checkpoints = new AtomicInteger();
        int start = wire.wire().requests().size();
        var pages = new JdbcCompactionPageAuthority(db);
        CompactionPlan plan;
        var original = source.request();
        try (var planner = finalArtifact.isPresent()
                ? finalArtifact.orElseThrow().recordedPlanner(source.declaration(), context.host())
                        .open(original, checkpoints::incrementAndGet)
                : WorkerCompactionPlanningLease.open(inventory.acquireService(source.declaration().provider(),
                        IcebergCompactionPlanningFormat.class).orElseThrow(), original, counted, resolved,
                        checkpoints::incrementAndGet)) {
            plan = planner.plan(original.run(), original.table(), original.budget(), checkpoints::incrementAndGet);
            assertThat(plan.table()).isEqualTo(original.table());
            assertThat(plan.source().token()).isEqualTo(original.run().versionBefore());
            assertThat(planner.settlesDurableNoRewrite()).isFalse();
            try (var preparation = new CompactionPlanPreparation(plan, planner, pages)) {
                var cursor = CompactionPlanPage.Cursor.start(plan);
                while (preparation.prepareVisit(cursor, 8, Duration.ofSeconds(30), checkpoints::incrementAndGet)) {
                    // Original bounded visit depends on the same admitted SDK cursor.
                }
            }
            assertThat(checkpoints.get()).isPositive();
            long target = Math.min(original.budget().maxOutputBytesPerGroup(),
                    PropertyUtil.propertyAsLong(first.metadata().properties(), TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT));
            var prepared = pages.planPreparation(plan).orElseThrow();
            assertThat(prepared.sealed()).isTrue();
            int files = 0;
            var cursor = CompactionPlanPage.Cursor.start(plan);
            while (true) {
                var page = prepared.page(cursor);
                for (var group : page.groups()) {
                    assertThat(group.inputFiles()).isEqualTo(GROUP_FILES);
                    assertThat(group.inputBytes()).isPositive();
                    assertThat(group.workingSetBytes()).isEqualTo(Math.max(group.inputBytes(),
                            Math.multiplyExact(group.inputFiles(), target)));
                    files += group.inputFiles();
                }
                if (page.next().isEmpty()) break;
                cursor = page.next().orElseThrow();
            }
            assertThat(files).isEqualTo(expectedFiles - expectedFiles % GROUP_FILES);
            String metadata = retained.plan().scope().tableRoot() + "/metadata/";
            if (finalArtifact.isEmpty()) {
                assertThat(lookups).contains(retained.metadataUri()).doesNotHaveDuplicates()
                        .allMatch(uri -> uri.startsWith(metadata));
                assertThat(lookups.size()).isEqualTo(retained.members().size() - expectedFiles);
            }
            var requests = wire.wire().requests();
            assertThat(requests.subList(start, requests.size()).stream()
                    .filter(r -> "GET".equals(r.method()) || "HEAD".equals(r.method())))
                    .isNotEmpty().allSatisfy(r -> {
                        assertThat(r.path()).contains("/warehouse/db/docs/metadata/");
                        assertThat(r.query()).startsWith("versionId=original-version");
                    });
            var metadataReads = requests.subList(start, requests.size()).stream()
                    .filter(r -> "GET".equals(r.method()) || "HEAD".equals(r.method()))
                    .map(r -> r.path().substring(r.path().indexOf("/warehouse/db/docs/metadata/")))
                    .collect(java.util.stream.Collectors.toSet());
            assertThat(metadataReads).containsExactlyInAnyOrderElementsOf(retained.members().keySet().stream()
                    .filter(uri -> uri.startsWith(metadata)).map(uri -> java.net.URI.create(uri).getPath()).toList());
            if (expectedFiles == GROUP_FILES) {
                var completed = IcebergRetainedCompactionWorkerFixture.verify(db, first, retained, wire, context,
                        prepared.page(CompactionPlanPage.Cursor.start(plan)), resolved, nativeRuntime,
                        finalArtifact.map(artifact -> new IcebergRetainedCompactionWorkerFixture.FinalizationCall(
                                artifact, planner, new IcebergOriginalStageGroups(inventory, resolved, 4096, 4))));
                if (finalSpool.isPresent()) {
                    try (var drafts = java.nio.file.Files.list(finalSpool.orElseThrow())) {
                        assertThat(drafts).isEmpty();
                    }
                }
                return completed;
            }
            return Optional.empty();
        }
    }

    record PlanningContext(IcebergCompactionAdmission.PlanningSource source,
            JdbcManagedSourceCatalog host, ExecutionAnchor anchor) {}

    private static PlanningContext planningSource(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCatalogPublication.Retained retained,
            Optional<IcebergCompactionFinalizationArtifact> finalArtifact) {
        var declaration = first.declaration();
        var identity = IcebergTableIdentity.of(first.metadata());
        String version = IcebergServingReadFixture.observeVersion(db, first);
        var tableId = retained.plan().controlTableId();
        var now = Instant.now();
        var control = new JdbcTableControlStore(db);
        var previous = control.findById(tableId).orElseThrow();
        if (!version.equals(previous.versionToken())) {
            control.saveWithObservation(previous.toBuilder().version(version, now)
                            .metadataRevision(Math.incrementExact(previous.metadataRevision())).build(),
                    new TableVersionObservation(tableId, version, previous.versionToken(), "ordinary-sdk-fixture", now));
        }
        var runId = UUID.randomUUID();
        var lease = new JdbcDistributedLease(db).tryAcquire("table-maintenance:" + tableId,
                "fixture-maintenance", Duration.ofMinutes(10)).orElseThrow();
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquireQuery(runId.toString(), "fixture-maintenance",
                "coordinator-incarnation", Duration.ofMinutes(10), retained.plan().tenant()).orElseThrow().anchor();
        var run = new ConnectorMaintenanceRun(tableId, runId, lease.holderId(), lease.epoch(), version);
        var actor = SecurityContext.newBuilder().setTenantId(retained.plan().tenant()).setPrincipal("owner").build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(declaration.deployment().catalog())
                .setCatalogIncarnationId(declaration.deployment().incarnation())
                .setCatalogRevision(declaration.deployment().revision()).setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var key = new SourceTableKey(actor.getTenantId(),
                new SchemaTableName(retained.plan().schema(), retained.plan().table()));
        var deadline = now.plus(Duration.ofMinutes(10));
        var admitted = WorkerCompactionRunAdmission.capture(BUDGET, deadline, catalog, identity,
                key.table().schema(), key.table().table(), anchor, actor);
        new JdbcTableControlMaintenanceStore(db).createRun(new TableMaintenanceRun(runId, tableId,
                MaintenanceOperation.COMPACT, "MANUAL", MaintenanceRunState.RUNNING, version, "",
                admitted.details(actor.getTenantId(), lease), actor.getPrincipal(), now, null));
        var ownership = new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections());
        var host = finalArtifact.isPresent()
                ? new JdbcManagedSourceCatalog(db, declaration.deployment(), ignored -> anchor,
                        new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(), ownership,
                        finalArtifact.orElseThrow())
                : new JdbcManagedSourceCatalog(db, declaration.deployment(), ignored -> anchor,
                        new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(), ownership);
        var original = host.admitIcebergCompactionReference(key, actor.getPrincipal(), run).orElseThrow();
        assertThat(original.admission().parent().digest()).isEqualTo(retained.digest());
        assertThat(original.admission().parent().memberCount()).isEqualTo(retained.members().size());
        return new PlanningContext(host.openIcebergCompactionPlanning(original, new CompactionPlanningRequest(run,
                key, identity, BUDGET, catalog, actor, deadline.toEpochMilli())), host, anchor);
    }
}
