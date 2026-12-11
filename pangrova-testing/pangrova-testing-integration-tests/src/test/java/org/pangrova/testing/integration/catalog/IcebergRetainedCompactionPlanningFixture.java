package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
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
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionQualification;
import org.pangrova.server.coordinator.bootstrap.IcebergCompactionCatalogs;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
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
import java.util.List;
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
    private static final int METADATA_WINDOW = 4096;
    private static final int METADATA_STREAMS = 4;
    private static final CompactionPlan.Budget BUDGET = new CompactionPlan.Budget(PAGE_GROUPS,
            512 * 1024, GROUP_FILES, IO_BYTES, WORKING_BYTES, GROUP_FILES, IO_BYTES);
    // Same provisioned Worker heap; a smaller legal V3 output target reserves concurrent scan/delete memory.
    private static final CompactionPlan.Budget DELETE_BUDGET = new CompactionPlan.Budget(PAGE_GROUPS,
            512 * 1024, GROUP_FILES, IO_BYTES, WORKING_BYTES, GROUP_FILES, IO_BYTES / 2);

    private IcebergRetainedCompactionPlanningFixture() {}

    static Optional<IcebergRetainedCompactionWorkerFixture.FinalRun> verify(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, S3SdkWireFixture.Session wire,
            int expectedFiles, Optional<ActualNativeTaskFixture> nativeRuntime, Optional<Path> finalSpool)
            throws Exception {
        var inventory = new PluginConnectorHandleFactory(IcebergRetainedCompactionPlanningFixture.class.getClassLoader(),
                secret -> {
                    assertThat(secret.tenantId()).isEqualTo(first.plan().tenant());
                    return "fixture";
                }, descriptor -> Optional.empty());
        try {
            return verifyWithArtifact(db, first, retained, wire, expectedFiles, nativeRuntime, finalSpool, inventory);
        } finally {
            inventory.shutdown();
        }
    }

    /** Actual accepted deleted parent: role-qualified planner, one original V3 group and registered Worker/CAS. */
    static IcebergRetainedCompactionWorkerFixture.FinalRun verifyDeleteAware(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, IcebergRetainedCompactionWorkerFixture.WireSession wire,
            Path spool) throws Exception {
        return verifyDeleteAware(db, first, retained, wire, spool, List.of());
    }

    static IcebergRetainedCompactionWorkerFixture.FinalRun verifyDeleteAware(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            IcebergCatalogPublication.Retained retained, IcebergRetainedCompactionWorkerFixture.WireSession wire,
            Path spool, List<Long> expectedRows) throws Exception {
        var inventory = new PluginConnectorHandleFactory(IcebergRetainedCompactionPlanningFixture.class.getClassLoader(),
                secret -> "fixture", descriptor -> Optional.empty());
        var incarnation = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(
                java.nio.file.Files.createDirectory(spool.resolve("delete-aware-worker")));
        boolean handedToWorker = false;
        try {
            var identity = incarnation.identity();
            var peer = new IcebergCompactionQualification.Peer(IcebergRetainedCompactionWorkerFixture.WORKER,
                    new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                            identity.ownershipDomainId(), identity.incarnationId()));
            var resolved = new HashMap<>(first.declaration().properties());
            String storage = "native.storage." + first.plan().provider().name().toLowerCase(java.util.Locale.ROOT);
            resolved.put(storage + ".access-key", "fixture");
            resolved.put(storage + ".secret-key", "fixture");
            var finalSpool = java.nio.file.Files.createDirectory(spool.resolve("delete-aware-final"));
            var artifact = new IcebergCompactionFinalizationArtifact(inventory, resolved,
                    new IcebergCompactionFinalizationFormat.MetadataResources(finalSpool, 2 * MIB, 4 * MIB,
                            METADATA_WINDOW, METADATA_STREAMS));
            var context = planningSource(db, first, retained, Optional.of(artifact), DELETE_BUDGET);
            var source = context.source();
            var catalogs = qualifiedCatalogs(db, inventory, finalSpool, context, java.util.Set.of(peer));
            var target = new WorkerCompactionRunHost.Target(new JdbcTableControlStore(db)
                    .findById(retained.plan().controlTableId()).orElseThrow(), MaintenanceOperation.COMPACT, "MANUAL",
                    source.request().run().versionBefore(), source.request().table(), source.request().catalog(),
                    source.request().security(), ignored -> Optional.empty(), source.requireActive());
            var request = source.request();
            var pages = new JdbcCompactionPageAuthority(db);
            try (var planner = catalogs.policy(candidate -> Optional.of(new WorkerCompactionRunHost.Limits(
                    DELETE_BUDGET, Duration.ofMinutes(10), 1, 2, Duration.ofSeconds(2), Duration.ofMillis(5))))
                    .recordedPlanner(target).orElseThrow().open(request, source.requireActive())) {
                var plan = planner.plan(request.run(), request.table(), request.budget(), source.requireActive());
                try (var preparation = new CompactionPlanPreparation(plan, planner, pages)) {
                    while (preparation.prepareVisit(CompactionPlanPage.Cursor.start(plan), 8,
                            Duration.ofSeconds(30), source.requireActive())) {
                        // Actual original durable page traversal.
                    }
                }
                var prepared = pages.planPreparation(plan).orElseThrow();
                assertThat(prepared.sealed()).isTrue();
                var page = prepared.page(CompactionPlanPage.Cursor.start(plan));
                assertThat(page.next()).isEmpty();
                assertThat(page.groups()).singleElement().satisfies(group -> {
                    assertThat(group.inputFiles()).isEqualTo(2);
                    assertThat(IcebergCompactionAdmission.isDeleteAwareReference(group)).isTrue();
                });
                handedToWorker = true;
                return IcebergRetainedCompactionWorkerFixture.verify(db, first, retained, wire, context, page,
                        resolved, Optional.empty(), Optional.of(new IcebergRetainedCompactionWorkerFixture.FinalizationCall(
                                artifact, planner, catalogs, expectedRows)), Optional.of(incarnation)).orElseThrow();
            }
        } finally {
            if (!handedToWorker) incarnation.closeAfterDrain(() -> {});
            inventory.shutdown();
        }
    }

    private static Optional<IcebergRetainedCompactionWorkerFixture.FinalRun> verifyWithArtifact(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCatalogPublication.Retained retained,
            S3SdkWireFixture.Session wire, int expectedFiles, Optional<ActualNativeTaskFixture> nativeRuntime,
            Optional<Path> finalSpool, PluginConnectorHandleFactory inventory) throws Exception {
        var resolved = new HashMap<>(first.declaration().properties());
        resolved.put("native.storage.s3.access-key", "fixture");
        resolved.put("native.storage.s3.secret-key", "fixture");
        var finalArtifact = finalSpool.map(spool -> new IcebergCompactionFinalizationArtifact(inventory, resolved,
                new IcebergCompactionFinalizationFormat.MetadataResources(spool, 2 * MIB, 4 * MIB,
                        METADATA_WINDOW, METADATA_STREAMS)));
        var context = planningSource(db, first, retained, finalArtifact);
        var source = context.source();
        var catalogs = finalSpool.map(spool -> qualifiedCatalogs(db, inventory, spool, context));
        var deploymentTarget = new WorkerCompactionRunHost.Target(new JdbcTableControlStore(db)
                .findById(retained.plan().controlTableId()).orElseThrow(), MaintenanceOperation.COMPACT, "MANUAL",
                source.request().run().versionBefore(), source.request().table(), source.request().catalog(),
                source.request().security(), ignored -> Optional.empty(), source.requireActive());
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
                ? catalogs.orElseThrow().policy(candidate -> Optional.of(new WorkerCompactionRunHost.Limits(
                        BUDGET, Duration.ofMinutes(10), 1, 2, Duration.ofSeconds(2), Duration.ofMillis(5))))
                        .recordedPlanner(deploymentTarget).orElseThrow().open(original, checkpoints::incrementAndGet)
                : WorkerCompactionPlanningLease.open(inventory.acquireService(source.declaration().provider(),
                        IcebergCompactionPlanningFormat.class).orElseThrow(), original,
                        new IcebergCompactionPlanningFormat.PlanningInput(counted, METADATA_WINDOW, METADATA_STREAMS),
                        resolved,
                        checkpoints::incrementAndGet)) {
            plan = planner.plan(original.run(), original.table(), original.budget(), checkpoints::incrementAndGet);
            assertThat(plan.table()).isEqualTo(original.table());
            assertThat(plan.source().token()).isEqualTo(original.run().versionBefore());
            assertThat(planner.settlesDurableNoRewrite()).isEqualTo(finalArtifact.isPresent());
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
                        if ("GET".equals(r.method())) {
                            assertThat(r.rangeBytes()).isBetween(1L, (long) METADATA_WINDOW);
                        }
                    });
            var metadataReads = requests.subList(start, requests.size()).stream()
                    .filter(r -> "GET".equals(r.method()) || "HEAD".equals(r.method()))
                    .map(r -> r.path().substring(r.path().indexOf("/warehouse/db/docs/metadata/")))
                    .collect(java.util.stream.Collectors.toSet());
            assertThat(metadataReads).containsExactlyInAnyOrderElementsOf(retained.members().keySet().stream()
                    .filter(uri -> uri.startsWith(metadata)).map(uri -> java.net.URI.create(uri).getPath()).toList());
            if (expectedFiles == 1 && finalArtifact.isPresent()) {
                verifyNoRewrite(db, retained, wire, context, pages, planner,
                        prepared.page(CompactionPlanPage.Cursor.start(plan)));
                return Optional.empty();
            }
            if (expectedFiles == GROUP_FILES) {
                var completed = IcebergRetainedCompactionWorkerFixture.verify(db, first, retained, wire, context,
                        prepared.page(CompactionPlanPage.Cursor.start(plan)), resolved, nativeRuntime,
                        finalArtifact.map(artifact -> new IcebergRetainedCompactionWorkerFixture.FinalizationCall(
                                artifact, planner, catalogs.orElseThrow())));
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

    private static void verifyNoRewrite(DataSource db, IcebergCatalogPublication.Retained retained,
            S3SdkWireFixture.Session wire, PlanningContext context, JdbcCompactionPageAuthority pages,
            WorkerCompactionPlanningLease planner, CompactionPlanPage empty) throws Exception {
        var plan = empty.cursor().plan();
        assertThat(empty.groups()).isEmpty();
        assertThat(empty.next()).isEmpty();
        var puts = wire.wire().requests().stream().filter(r -> "PUT".equals(r.method())).count();
        var original = context.source();
        var input = new IcebergCompactionAdmission.PublicationInput(original.original(), original.request(), plan);
        var issued = pages.issue(empty).issued();
        assertThat(issued.attempts()).isEmpty();
        assertThat(pages.settleAfterDrains(issued, java.util.List.of()).settled())
                .contains(java.util.List.of());
        planner.completeNoRewrite(plan, empty, original.requireActive());
        // Reopen the durable terminal with the same original owner; a replay must not produce another PUT.
        context.host().completeIcebergCompactionNoRewrite(input, empty);
        var terminal = new JdbcTableControlMaintenanceStore(db).findRun(plan.run().runId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.SKIPPED);
        assertThat(terminal.versionAfter()).isEqualTo(plan.run().versionBefore());
        assertThat(terminal.details()).containsEntry("iceberg_no_rewrite", original.original().admission().plan().fingerprint())
                .containsEntry("iceberg_no_rewrite_plan", plan.fingerprint());
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT count(*) FROM write_commit_reserved_objects WHERE execution_id=?
                """)) {
            query.setString(1, plan.run().runId().toString());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        assertThat(wire.wire().requests().stream().filter(r -> "PUT".equals(r.method())).count()).isEqualTo(puts);
        assertThat(original.original().admission().parent().metadataUri()).isEqualTo(retained.metadataUri());
    }

    private static IcebergCompactionCatalogs qualifiedCatalogs(DataSource db, PluginConnectorHandleFactory inventory,
            Path spool, PlanningContext context) {
        return qualifiedCatalogs(db, inventory, spool, context, java.util.Set.of());
    }

    private static IcebergCompactionCatalogs qualifiedCatalogs(DataSource db, PluginConnectorHandleFactory inventory,
            Path spool, PlanningContext context, java.util.Set<IcebergCompactionQualification.Peer> deleteAware) {
        var request = context.source().request();
        var exact = new IcebergCompactionQualification(request.catalog(), request.tenant(),
                new IcebergCompactionFinalizationFormat.MetadataResources(spool, 2 * MIB, 4 * MIB,
                        METADATA_WINDOW, METADATA_STREAMS), java.util.Map.of(), deleteAware);
        var ownership = new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections());
        return new IcebergCompactionCatalogs(java.util.List.of(exact),
                new PostgresCatalogDeploymentRepository(db)::getCatalogDescriptor, inventory,
                secret -> {
                    assertThat(secret.tenantId()).isEqualTo(request.tenant());
                    return "fixture";
                },
                (deployment, verifier) -> new JdbcManagedSourceCatalog(db, deployment, ignored -> context.anchor(),
                        new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(), ownership, verifier),
                deployment -> context.host()::openIcebergCompactionStage);
    }

    record PlanningContext(IcebergCompactionAdmission.PlanningSource source,
            JdbcManagedSourceCatalog host, ExecutionAnchor anchor) {}

    private static PlanningContext planningSource(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCatalogPublication.Retained retained,
            Optional<IcebergCompactionFinalizationArtifact> finalArtifact) {
        return planningSource(db, first, retained, finalArtifact, BUDGET);
    }

    private static PlanningContext planningSource(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first, IcebergCatalogPublication.Retained retained,
            Optional<IcebergCompactionFinalizationArtifact> finalArtifact, CompactionPlan.Budget selectedBudget) {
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
        var admitted = WorkerCompactionRunAdmission.capture(selectedBudget, deadline, catalog, identity,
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
                key, identity, selectedBudget, catalog, actor, deadline.toEpochMilli())), host, anchor);
    }
}
