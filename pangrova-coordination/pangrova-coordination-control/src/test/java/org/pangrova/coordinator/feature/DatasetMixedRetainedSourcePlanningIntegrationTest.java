package org.pangrova.coordinator.feature;

import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.lance.LanceHistoricalReadFixture;
import org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.FixtureCatalog;
import org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.Selected;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.query.execution.split.SplitPlacementWeight;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.append;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.createSource;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.logical;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.selectSource;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.store;

/** Actual mixed-format version-vector metadata planning; not native/Flight/production route admission. */
class DatasetMixedRetainedSourcePlanningIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void mixedIcebergLanceQualificationRetainsEveryMemberUntilActualQueryRetires() throws Exception {
        verifyMixed(MigratedPostgres.create(), warehouse);
    }

    private static void verifyMixedCoverageBudget() {
        var budget = new DatasetRetainedSourceAuthority.CoverageBudget(
                new org.pangrova.connector.api.metadata.SplitPlanningBudget(
                        System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10), 2));
        budget.record();
        budget.record();
        assertThatThrownBy(budget::record).hasMessageContaining("stage capacity");
        var expired = new DatasetRetainedSourceAuthority.CoverageBudget(
                new org.pangrova.connector.api.metadata.SplitPlanningBudget(System.nanoTime() - 1, 2));
        assertThatThrownBy(expired::requireCurrent).hasMessageContaining("stage deadline");
    }

    @Test
    void actualRetainedIcebergLanceJoinReopensItsGenerationAllocation() throws Exception {
        verifyMaterializedPlan(MigratedPostgres.create(), warehouse);
    }

    static void verifyMaterializedPlan(DataSource db, Path warehouse) throws Exception {
        verifyMixed(db, warehouse, true);
    }

    static void verifyMixed(DataSource db, Path warehouse) throws Exception {
        verifyMixed(db, warehouse, false);
    }

    private static void verifyMixed(DataSource db, Path warehouse, boolean materialize) throws Exception {
        verifyMixedCoverageBudget();
        Path icebergWarehouse = warehouse.resolve("iceberg");
        Path lanceWarehouse = warehouse.resolve("lance");
        java.nio.file.Files.createDirectories(icebergWarehouse);
        var directory = new PostgresCatalogDeploymentRepository(db);
        directory.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of("warehouse", icebergWarehouse.toString()), "", Set.of("tenant-a")));
        try (var sdk = new HadoopCatalog(new Configuration(), icebergWarehouse.toString());
                var lance = LanceHistoricalReadFixture.open(db, lanceWarehouse,
                        name -> CatalogExecutionBindingFactory.from(
                                directory.getCatalogDescriptor(name).orElseThrow()).toByteArray())) {
            sdk.createNamespace(Namespace.of("raw"));
            var iceberg = new IcebergMetadata(sdk, "lake");
            var iceManager = new IcebergSplitManager("lake", sdk, new IcebergExpressionToSubstrait(), iceberg);
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), directory,
                    descriptor -> "iceberg".equals(descriptor.provider())
                            ? new FixtureCatalog(descriptor, ignored -> iceberg, iceManager)
                            : new FixtureCatalog(descriptor, lance.connector()::getMetadata,
                                    lance.connector().getSplitManager()), null, null);
            try {
                registry.initialize();
                var context = new QuerySession("mixed-read", Map.of(), new UserIdentity("owner", Set.of(), Map.of(),
                        Instant.EPOCH), "tenant-a", Optional.empty(),
                        new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
                var iceSession = SessionContextConverter.toConnectorSession(context, "lake", "raw");
                var lanceSession = SessionContextConverter.toConnectorSession(context, lance.catalog(),
                        lance.table().schema());
                var first = createSource(sdk, iceberg, iceSession, "a");
                var lanceMetadata = lance.connector().getMetadata(lanceSession);
                var current = lanceMetadata.getTableHandle(lanceSession, lance.table());
                var selected = lanceMetadata.bindRead(lanceSession, current.withTimeTravelSnapshot("1"));
                assertThat(selected.declaration().metadata().columns()).containsExactly("id", "label");
                assertThat(selected.schemaIdentity()).isEmpty(); // No certified Lance format field-ID allocation.
                var identity = selected.handle().tableIdentity().orElseThrow();
                assertThat(identity.location()).isNotBlank();
                assertThat(identity.schemaFingerprint()).isNotBlank();
                var second = new Selected(new Source(lance.catalog() + "." + lance.table(), "1",
                        identity.format(), identity.formatTableUuid(), identity.location(), identity.schemaFingerprint()),
                        identity, selected, lance.table().table());
                if (!materialize) {
                    DatasetServerEnrollmentFixture.verify(db, registry, context, first, second, MIXED_SQL, sdk);
                }
                verifyMixedPlanning(db, registry, context, first, second, sdk, iceberg, iceSession, lanceSession,
                        materialize);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static final String MIXED_SQL = "SELECT a.id AS left_id, l.id AS right_id "
            + "FROM lake.raw.a a JOIN lance_schema.db.records l ON a.id=CAST(l.id AS BIGINT)";

    private static void verifyMixedPlanning(DataSource db, CatalogRegistry registry, QuerySession context,
            Selected first, Selected second, HadoopCatalog lake, IcebergMetadata iceberg,
            ConnectorSession iceSession, ConnectorSession lanceSession, boolean materialize) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var relation = compileMixed(first, second);
        var qualification = DatasetRetainedSourceAuthority.qualificationPlanner(registry);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "mixed"), 1);
        String iceCatalog = RetainedCatalogDeployment.open(registry, "lake", "tenant-a").fingerprint();
        String lanceCatalog = RetainedCatalogDeployment.open(registry, "lance_schema", "tenant-a").fingerprint();
        var schema = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
        var definition = new Definition(key, first.source(), relation.outputNames(),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema), now.plusSeconds(120),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("mixed")).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, iceCatalog);
        var a = new DatasetSourceHold(first.source(), iceCatalog, first.selection().sourceIdentity(), definition.pinOwner());
        var b = new DatasetSourceHold(second.source(), lanceCatalog, second.selection().sourceIdentity(),
                SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                        definition.pinOwner(), second.source().id())).id());
        var logical = logical(key, Map.of(a.source().id(), a.source().snapshot(),
                b.source().id(), b.source().snapshot()), relation, MIXED_SQL, now, definition.retentionUntil());
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "mixed"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var store = store(db, intent, new JdbcExecutionTransactionFence());
        store.createWithSources(logical, definition, List.of(b, a), false, now);
        DatasetVersionDescriptionFixture.verify(db, store, registry, context, key,
                TrainingDatasetState.DEFINED, List.of(a.source(), b.source()));
        store.reservePublication(key, intent, now);
        var retention = new TrainingDatasetSourceRetention(registry, java.util.Optional.empty());
        store.confirmSourceHold(key, intent, a, hold ->
                retention.pin(hold.source(), hold.owner(), iceSession, hold.catalogSha256()), now);
        store.confirmSourceHold(key, intent, b, hold ->
                retention.pin(hold.source(), hold.owner(), lanceSession, hold.catalogSha256()), now);
        verifyLanceTrainingAllocation(registry, lanceSession, second);
        if (materialize) {
            verifyOrdinaryExport(db, registry, relation, key, logical, a, b, iceSession, lanceSession);
            return;
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var anchor = anchors.tryAcquireLimitedQuery(context.queryId(), "coordinator", "qualification-process",
                Duration.ofMinutes(2), context.tenantId(), 4).orElseThrow().anchor();
        var tracker = new org.pangrova.coordinator.task.CoordinatorTaskTracker();
        var state = new org.pangrova.query.lifecycle.QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(context.queryId()));
        var admitted = context.withQueryAuthority(authority);
        var expired = definition.retentionUntil().plusSeconds(1);
        QualificationProof proof;
        try {
            authority.beginMetadata("lake", () -> registry.getCatalog("lake").getMetadata(iceSession));
            authority.beginMetadata("lance_schema", () -> registry.getCatalog("lance_schema").getMetadata(lanceSession));
            proof = qualifyAndPrepare(db, store, definition, intent, admitted, relation, registry, anchor, now);
            append(lake.loadTable(TableIdentifier.of("raw", "a")), "later", 9L);
            var rebound = selectSource(iceberg, iceSession, "a", a.source().snapshot());
            var replay = compileMixed(rebound, second);
            var restarted = store(db, intent, new JdbcExecutionTransactionFence());
            DatasetVersionDescriptionFixture.verify(db, restarted, registry, context, key,
                    TrainingDatasetState.PUBLISHING, List.of(a.source(), b.source()));
            assertThat(qualification.inspectCandidate(restarted, key, intent, now,
                    admitted, replay)).isEqualTo(proof.plan());
            assertThat(qualification.qualifyCandidate(restarted, key, intent, now.plusMillis(1),
                    admitted, replay)).isEqualTo(proof.receipt());
            var reopened = qualification.prepareQualificationPlan(restarted, proof.request(), intent,
                    now, admitted, replay);
            verifyReopenedMetadata(proof, reopened);
            // A real later Iceberg snapshot must not silently substitute for the original retained selection.
            var table = lake.loadTable(TableIdentifier.of("raw", "a"));
            var newSource = selectSource(iceberg, iceSession, "a", Long.toString(table.currentSnapshot().snapshotId()));
            var changed = compileMixed(newSource, second);
            assertThatThrownBy(() -> qualification.prepareQualificationPlan(restarted,
                    proof.request(), intent, now, admitted, changed)).isInstanceOf(IllegalStateException.class);
            // Independently test the durable V193 coverage comparison, without claiming this is SDK drift.
            assertThatThrownBy(() -> restarted.snapshotQualifications().prepareQualification(
                    proof.request(), intent, now, ignored -> Sha256Digests.sha256Hex("different coverage")))
                    .hasMessageContaining("exact stored vector coverage");
            // An out-of-band disappearance of this disposable test owner cannot authorize a new
            // private lease even though the immutable qualification receipt and SQL member remain.
            retention.unpin(b.source(), b.owner(), lanceSession, b.catalogSha256());
            assertThatThrownBy(() -> qualification.prepareQualification(restarted,
                    proof.request(), intent, now, admitted, replay)).isInstanceOf(IllegalStateException.class);
            retention.validate(a.source(), a.owner(), iceSession, a.catalogSha256());
            assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);
            assertThat(store.find(key).orElseThrow().readManifestSha256()).isEmpty();
            requireRetirementBarrier(db, store, proof.request(), now, expired);
        } finally {
            state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
            tracker.sealQueryIssuance(context.queryId());
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(context.queryId());
        }
        // Actual ordinary local owner retirement removes the execution anchor and bound tenant
        // reservation atomically. No task-level drain, expired lease or fabricated receipt.
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(store.reconcileRetiredSnapshotReads(32, expired)).isZero();
        assertThat(store.snapshotQualifications().findQualification(context.tenantId(), context.queryId())
                .orElseThrow().state()).isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(store.snapshotQualifications().reconcileQualification(proof.request(), expired)).isTrue();
        assertThat(store.snapshotQualifications().findQualification(context.tenantId(), context.queryId())
                .orElseThrow().state()).isEqualTo(TrainingDatasetReadState.DRAINED);
        var claims = store.claimSourceReleases(key, expired);
        assertThat(claims).extracting(claim -> claim.hold()).containsExactly(a, b);
        retention.unpin(a.source(), a.owner(), iceSession, a.catalogSha256());
        store.acknowledgeSourceRelease(claims.get(0), expired);
        assertThat(store.claimSourceReleases(key, expired)).containsExactly(claims.get(1));
        retention.unpin(b.source(), b.owner(), lanceSession, b.catalogSha256());
        store.acknowledgeSourceRelease(claims.get(1), expired);
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(store.snapshotQualifications().findQualification(context.tenantId(), context.queryId()))
                .isPresent();
        verifyUnacknowledgedAcquisition(db, relation, definition, a, b, retention, iceSession, lanceSession, true);
        verifyUnacknowledgedAcquisition(db, relation, definition, a, b, retention, iceSession, lanceSession, false);
    }

    /** Real historical SDK fragment membership, with an independently persisted source hold. */
    private static void verifyOrdinaryExport(DataSource db, CatalogRegistry registry, AuthorizedRelation relation,
            Key key, org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical,
            DatasetSourceHold a, DatasetSourceHold b, ConnectorSession iceSession, ConnectorSession lanceSession)
            throws Exception {
        // Exercise the real protected materialization planner on the two held SDK inputs.
        // The SNAPSHOT fixture does not bind the job or grant public materialized admission.
        String root = registry.getCatalog("lake").getDescriptor().properties().get("warehouse") + "/exports";
        var exportPlanner = new DurableTabularExportPlanner(new SnapshotGenerationSplitPlanner(registry), root, registry);
        var export = new DurableTabularExportPlanner.ExportDefinition("tenant-a",
                org.pangrova.ai.control.enums.CatalogExportKind.TRAINING_DATASET, "lake", "ml", "mixed", 1,
                a.source().id(), logical.definitionSha256(), "training-dataset/" + logical.definitionSha256());
        var retained = List.of(new RetainedTrainingExportSources.Member(a, iceSession,
                        RetainedCatalogDeployment.open(registry, "lake", "tenant-a")),
                new RetainedTrainingExportSources.Member(b, lanceSession,
                        RetainedCatalogDeployment.open(registry, "lance_schema", "tenant-a")));
        var ordinary = exportPlanner.prepareRetained(export, "owner", relation, retained);
        assertThat(ordinary.job().dependencySet().tabularInputs().orElseThrow().snapshots())
                .containsExactlyInAnyOrderEntriesOf(logical.sourceSnapshots());
        var stageSources = new java.util.HashSet<String>();
        for (var page : ordinary.pages()) {
            var keys = ordinary.dispatch().stageGraph().requireStage(page.stageId()).sourceKeys();
            for (var split : page.splits()) {
                var decoded = DataSplit.parseFrom(split.canonicalSplitBytes());
                assertThat(keys).contains(decoded.getSourceId());
                assertThat(decoded.getSourceSnapshot()).isEqualTo(logical.sourceSnapshots().get(decoded.getSourceId()));
                stageSources.add(decoded.getSourceId());
            }
        }
        assertThat(stageSources).isEqualTo(logical.sourceSnapshots().keySet());
        // This is the ordinary production PG generation store, not a snapshot fixture's job sink.
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(db, key.id().tenantId(), "owner",
                ordinary.dispatch().authorizationScope());
        var builds = org.pangrova.coordinator.testinfra.ModelAuthorityFixtures.artifacts().builds(db);
        builds.createJob(ordinary.job(), ordinary.dispatch(), ordinary.pages());
        var reopenedJobs = org.pangrova.coordinator.testinfra.ModelAuthorityFixtures.artifacts().builds(db);
        assertThat(reopenedJobs.findJob(key.id().tenantId(), ordinary.job().jobId()).orElseThrow().dependencySet())
                .isEqualTo(ordinary.job().dependencySet());
        assertThat(reopenedJobs.loadAuthorizedDispatchSpec(key.id().tenantId(), ordinary.job().jobId()).stageGraph())
                .isEqualTo(ordinary.dispatch().stageGraph());
        assertThatThrownBy(() -> exportPlanner.prepareRetained(export, "owner", relation, List.of(retained.get(0))))
                .hasMessageContaining("exact set");
        assertThatThrownBy(() -> exportPlanner.prepareRetained(export, "someone-else", relation, retained))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    private static void verifyLanceTrainingAllocation(CatalogRegistry registry, ConnectorSession session,
            Selected selected) throws Exception {
        var deployment = RetainedCatalogDeployment.open(registry, "lance_schema", "tenant-a");
        var splits = new SnapshotGenerationSplitPlanner(registry).enumerateSelected(
                new QualifiedTableName("lance_schema", "db", "records"), "1", session,
                selected.selection(), deployment);
        assertThat(splits).hasSize(3);
        for (var split : splits) {
            var data = DataSplit.parseFrom(split.canonicalSplitBytes());
            assertThat(data.getLength()).isZero();
            assertThat(data.getFileDetail().getScanPartition().getPhysicalRows()).isEqualTo(1);
            assertThat(SplitPlacementWeight.forBoundSplit(data)).isGreaterThan(1L);
            // Membership of an accepted snapshot is not an exact object byte range or a row locator.
            assertThat(ExactSourceReadContract.publicationScope(data)).isEmpty();
        }
        var planned = TrainingExportPartitionPlanner.allocate(2, splits);
        var reversed = new ArrayList<>(splits);
        java.util.Collections.reverse(reversed);
        assertThat(TrainingExportPartitionPlanner.allocate(2, reversed)).isEqualTo(planned);
        assertThat(planned.pages()).hasSize(2);
        assertThat(planned.pages().stream().flatMap(List::stream)).containsExactlyInAnyOrderElementsOf(splits);
    }

    /** Actual connector-side acquisition succeeded, but its independent lifecycle transaction did not. */
    private static void verifyUnacknowledgedAcquisition(DataSource db, AuthorizedRelation relation,
            Definition original, DatasetSourceHold first, DatasetSourceHold second,
            TrainingDatasetSourceRetention retention, ConnectorSession ice, ConnectorSession lance,
            boolean uncertainLance) {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        String name = uncertainLance ? "uncertain_lance" : "uncertain_iceberg";
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var definition = new Definition(key, original.source(), original.columns(), original.outputSchemaBase64(),
                original.outputSchemaSha256(), now.plusSeconds(120),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(name)).id(),
                original.strategy(), original.sourceCatalogSha256());
        var a = new DatasetSourceHold(first.source(), first.catalogSha256(), first.readIdentity(), definition.pinOwner());
        var b = new DatasetSourceHold(second.source(), second.catalogSha256(), second.readIdentity(),
                SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                        definition.pinOwner(), second.source().id())).id());
        var logical = logical(key, Map.of(a.source().id(), a.source().snapshot(),
                b.source().id(), b.source().snapshot()), relation, MIXED_SQL, now, definition.retentionUntil());
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", name), Set.of(), Privilege.ALTER,
                AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var store = store(db, intent, new JdbcExecutionTransactionFence());
        store.createWithSources(logical, definition, List.of(a, b), false, now);
        store.reservePublication(key, intent, now);
        var confirmed = uncertainLance ? a : b;
        var uncertain = uncertainLance ? b : a;
        var confirmedSession = uncertainLance ? ice : lance;
        var uncertainSession = uncertainLance ? lance : ice;
        store.confirmSourceHold(key, intent, confirmed, hold -> retention.pin(hold.source(), hold.owner(),
                confirmedSession, hold.catalogSha256()), now);
        assertThatThrownBy(() -> store.confirmSourceHold(key, intent, uncertain, hold -> {
            retention.pin(hold.source(), hold.owner(), uncertainSession, hold.catalogSha256());
            throw new IllegalStateException("real provider commit acknowledgement lost");
        }, now)).hasMessageContaining("acknowledgement lost");
        retention.validate(uncertain.source(), uncertain.owner(), uncertainSession, uncertain.catalogSha256());
        store.retire(key, now);
        var expired = definition.retentionUntil().plusSeconds(1);
        var claims = store.claimSourceReleases(key, expired);
        assertThat(claims).hasSize(2);
        var unpin = claims.stream().filter(c -> c.hold().equals(confirmed)).findFirst().orElseThrow();
        var revoke = claims.stream().filter(c -> c.hold().equals(uncertain)).findFirst().orElseThrow();
        assertThat(unpin.action()).isEqualTo(TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
        assertThat(revoke.action()).isEqualTo(TrainingDatasetReleaseAction.REVOKE_UNCERTAIN);
        retention.unpin(confirmed.source(), confirmed.owner(), confirmedSession, confirmed.catalogSha256());
        store.acknowledgeSourceRelease(unpin, expired);
        var recovered = store(db, intent, new JdbcExecutionTransactionFence());
        assertThat(recovered.claimSourceReleases(key, expired)).containsExactly(revoke);
        boolean revoked = retention.revokeUnconfirmed(uncertain.source(), uncertain.owner(),
                uncertainSession, uncertain.catalogSha256());
        if (uncertainLance) {
            assertThat(revoked).isTrue();
            assertThatThrownBy(() -> retention.validate(uncertain.source(), uncertain.owner(),
                    uncertainSession, uncertain.catalogSha256())).hasMessageContaining("no active pin");
            assertThatThrownBy(() -> retention.pin(uncertain.source(), uncertain.owner(),
                    uncertainSession, uncertain.catalogSha256())).hasMessageContaining("no active pin");
            assertThat(recovered.acknowledgeSourceRelease(revoke, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
        } else {
            assertThat(revoked).isFalse();
            retention.validate(uncertain.source(), uncertain.owner(), uncertainSession, uncertain.catalogSha256());
            assertThat(recovered.find(key).orElseThrow().pinState()).isEqualTo(TrainingDatasetPinState.RELEASING);
            assertThat(recovered.claimSourceReleases(key, expired)).containsExactly(revoke);
        }
    }

    private record QualificationProof(SnapshotQualificationReceipt receipt, ReadRequest request,
                                      DatasetRetainedSourceAuthority.CandidatePlan plan,
                                      DatasetRetainedSourceAuthority.PreparedQualificationPlan handoff) {}

    private static QualificationProof qualifyAndPrepare(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            Definition definition, Intent intent, QuerySession caller, AuthorizedRelation relation,
            CatalogRegistry registry, ExecutionAnchor anchor, Instant now) throws Exception {
        Key key = definition.key();
        var qualification = DatasetRetainedSourceAuthority.qualificationPlanner(registry);
        var plan = qualification.inspectCandidate(store, key, intent, now, caller, relation);
        assertThat(plan.sources().get("lake.raw.a").count()).isOne();
        assertThat(plan.sources().get("lance_schema.db.records").count()).isEqualTo(3);
        var request = ReadRequest.snapshot(key, plan.manifestSha256(), intent.principal(), caller.queryId(),
                definition.columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(60));
        assertThatThrownBy(() -> qualification.prepareQualification(store, request, intent,
                now, caller, relation)).hasMessageContaining("no immutable metadata qualification");
        var receipt = qualification.qualifyCandidate(store, key, intent, now, caller, relation);
        assertThat(receipt.manifestSha256()).isEqualTo(plan.manifestSha256());
        assertThat(receipt.coverageSha256()).isEqualTo(plan.coverageSha256());
        assertThat(receipt.memberCount()).isEqualTo(2);
        assertThat(store.find(key).orElseThrow().readManifestSha256()).isEmpty();
        var handoff = qualification.prepareQualificationPlan(store, request, intent,
                now, caller, relation);
        var lease = handoff.lease();
        assertThat(lease.state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(handoff.coverageSha256()).isEqualTo(receipt.coverageSha256());
        verifyStableMetadataPages(handoff, plan);
        assertThat(store.findRead(caller.tenantId(), caller.queryId())).isEmpty();
        assertThat(store.findReadByExecution(caller.queryId())).isEmpty();
        assertThat(store.snapshotQualifications().findQualification(caller.tenantId(), caller.queryId())).contains(lease);
        assertThat(store.activateRead(request, now)).isFalse();
        assertThatThrownBy(() -> store.prepareRead(request, intent, now)).hasMessageContaining("live published range");
        var stale = ReadRequest.snapshot(key, plan.manifestSha256(), intent.principal(), caller.queryId(),
                definition.columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken() + 1,
                request.expiresAt());
        assertThatThrownBy(() -> qualification.prepareQualification(store, stale, intent,
                now, caller, relation))
                .isInstanceOf(org.pangrova.query.api.exception.ExecutionOwnerLostException.class);
        requireImmutableQualification(db, request);
        return new QualificationProof(receipt, request, plan, handoff);
    }

    private static void verifyReopenedMetadata(QualificationProof proof,
            DatasetRetainedSourceAuthority.PreparedQualificationPlan reopened) {
        assertThat(reopened.lease().state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(reopened.coverageSha256()).isEqualTo(proof.receipt().coverageSha256());
        String source = "lance_schema.db.records";
        var checkpoint = proof.handoff().page(source, proof.handoff().start(source), 1).next();
        assertThat(reopened.page(source, checkpoint, 2))
                .isEqualTo(proof.handoff().page(source, checkpoint, 2));
    }

    private static void verifyStableMetadataPages(DatasetRetainedSourceAuthority.PreparedQualificationPlan handoff,
            DatasetRetainedSourceAuthority.CandidatePlan plan) throws Exception {
        String ice = "lake.raw.a";
        String lance = "lance_schema.db.records";
        verifyPriorCoverageEncoding(plan);
        var icePage = handoff.page(ice, handoff.start(ice), 256);
        assertThat(icePage.members()).containsExactlyElementsOf(plan.sources().get(ice).identities());
        assertThat(icePage.complete()).isTrue();
        var start = handoff.start(lance);
        var first = handoff.page(lance, start, 1);
        assertThat(first.members()).hasSize(1);
        assertThat(first.complete()).isFalse();
        assertThat(handoff.page(lance, start, 1)).isEqualTo(first);
        var rest = handoff.page(lance, first.next(), 2);
        assertThat(rest.members()).hasSize(2);
        assertThat(rest.complete()).isTrue();
        var all = new ArrayList<>(first.members());
        all.addAll(rest.members());
        assertThat(all).containsExactlyElementsOf(plan.sources().get(lance).identities());
        assertThat(all).doesNotHaveDuplicates();
        var exhausted = handoff.page(lance, rest.next(), 1);
        assertThat(exhausted.members()).isEmpty();
        assertThat(exhausted.complete()).isTrue();
        assertThat(exhausted.next()).isEqualTo(rest.next());
        assertThatThrownBy(() -> handoff.page(ice, first.next(), 1)).hasMessageContaining("exact source or lease");
        assertThatThrownBy(() -> handoff.page(lance, start, 257)).hasMessageContaining("exact source or lease");
        assertThatThrownBy(() -> handoff.start("other.source.table")).hasMessageContaining("Unknown qualified");
        verifyWrongCheckpoint(handoff, first.next(), rest.members().get(0));
        var duplicate = List.of(first.members().get(0), first.members().get(0));
        assertThatThrownBy(() -> new DatasetRetainedSourceAuthority.SplitCoverage(2,
                plan.sources().get(lance).sha256(), duplicate)).hasMessageContaining("canonical order");
    }

    private static void verifyPriorCoverageEncoding(DatasetRetainedSourceAuthority.CandidatePlan plan)
            throws java.io.IOException {
        // Independent original V193 framing, now evaluated over real source-qualified metadata.
        var sources = new java.util.TreeMap<String, DatasetRetainedSourceAuthority.SplitCoverage>(
                org.pangrova.common.text.Utf8Order::compareUnsigned);
        sources.putAll(plan.sources());
        var vector = new java.io.ByteArrayOutputStream();
        try (var output = new java.io.DataOutputStream(vector)) {
            frame(output, "dataset-source-vector-coverage-v1");
            frame(output, plan.manifestSha256());
            frame(output, Integer.toString(sources.size()));
            for (var source : sources.entrySet()) {
                var bytes = new java.io.ByteArrayOutputStream();
                try (var splits = new java.io.DataOutputStream(bytes)) {
                    splits.write("dataset-source-split-set-v1".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    splits.writeInt(Math.toIntExact(source.getValue().count()));
                    var oldOrder = new java.util.TreeMap<String, String>(
                            org.pangrova.common.text.Utf8Order::compareUnsigned);
                    source.getValue().identities().forEach(split ->
                            oldOrder.put(split.splitId(), split.descriptorSha256()));
                    for (var split : oldOrder.entrySet()) {
                        frame(splits, split.getKey());
                        frame(splits, split.getValue());
                    }
                }
                var oldDigest = Sha256Digests.sha256Hex(bytes.toByteArray());
                assertThat(source.getValue().sha256()).isEqualTo(oldDigest);
                frame(output, source.getKey());
                frame(output, Long.toString(source.getValue().count()));
                frame(output, oldDigest);
            }
        }
        assertThat(plan.coverageSha256()).isEqualTo(Sha256Digests.sha256Hex(vector.toByteArray()));
    }

    private static void frame(java.io.DataOutputStream stream, String value) throws java.io.IOException {
        byte[] bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        stream.writeInt(bytes.length);
        stream.write(bytes);
    }

    private static void verifyWrongCheckpoint(DatasetRetainedSourceAuthority.PreparedQualificationPlan handoff,
            DatasetRetainedSourceAuthority.QualificationCheckpoint checkpoint,
            DatasetRetainedSourceAuthority.SplitIdentity wrongMember) {
        String source = checkpoint.sourceId();
        var otherLease = new DatasetRetainedSourceAuthority.QualificationCheckpoint("0".repeat(64),
                checkpoint.coverageSha256(), source, checkpoint.nextIndex(), checkpoint.previous());
        var otherCoverage = new DatasetRetainedSourceAuthority.QualificationCheckpoint(checkpoint.leaseSha256(),
                "0".repeat(64), source, checkpoint.nextIndex(), checkpoint.previous());
        var wrongPrevious = new DatasetRetainedSourceAuthority.QualificationCheckpoint(checkpoint.leaseSha256(),
                checkpoint.coverageSha256(), source, checkpoint.nextIndex(), Optional.of(wrongMember));
        var wrongIndex = new DatasetRetainedSourceAuthority.QualificationCheckpoint(checkpoint.leaseSha256(),
                checkpoint.coverageSha256(), source, 99, checkpoint.previous());
        for (var invalid : List.of(otherLease, otherCoverage, wrongPrevious, wrongIndex)) {
            assertThatThrownBy(() -> handoff.page(source, invalid, 1)).hasMessageContaining("exact source or lease");
        }
    }

    private static void requireImmutableQualification(DataSource db, ReadRequest request) throws Exception {
        // Multiple independent qualification receipts and already drained leases can coexist.
        // Prove the exact current member set and read owner, not arbitrary earlier rows.
        var id = request.key().id();
        Object[] key = {id.tenantId(), id.catalogName(), id.schemaName(), id.datasetName(), request.key().version()};
        String version = " WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=(?,?,?,?,?)";
        String read = " WHERE read_purpose='QUALIFICATION' AND tenant_id=? AND read_id=?";
        try (var connection = db.getConnection()) {
            rejectMutation(connection, "UPDATE dataset_snapshot_qualifications SET coverage_sha256=repeat('f',64)"
                    + version, "immutable", key);
            rejectMutation(connection, "DELETE FROM dataset_snapshot_qualifications" + version, "immutable", key);
            rejectMutation(connection, "UPDATE training_dataset_read_leases SET state='ACTIVE'" + read,
                    "no active data route", id.tenantId(), request.readId());
            rejectMutation(connection, "UPDATE training_dataset_read_leases SET state='DRAINED',"
                    + "drained_at=clock_timestamp()" + read, "actual whole-query retirement", id.tenantId(), request.readId());
            rejectMutation(connection, "UPDATE dataset_source_retention_members SET pin_state='RELEASED'" + version,
                    "transition lacks an exact", key);
        }
    }

    private static void rejectMutation(java.sql.Connection connection, String statement, String failure, Object... values)
            throws Exception {
        try (var command = connection.prepareStatement(statement)) {
            for (int i = 0; i < values.length; i++) command.setObject(i + 1, values[i]);
            assertThatThrownBy(command::executeUpdate).hasMessageContaining(failure);
        }
    }

    private static void requireRetirementBarrier(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            ReadRequest request, Instant now, Instant expired) throws Exception {
        var key = request.key();
        store.retire(key, now);
        assertThat(store.snapshotQualifications().closeQualification(request, now)).isTrue();
        assertThat(store.snapshotQualifications().reconcileQualification(request, expired)).isFalse();
        assertThat(store.claimSourceReleases(key, expired)).isEmpty();
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRING);
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
            query.setString(1, request.readId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("CLOSING");
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static AuthorizedRelation compileMixed(Selected ice, Selected lance) {
        var root = CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema()).add("a", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).build();
            }
        });
        root.plus().add("lance_schema", new AbstractSchema()).add("db", new AbstractSchema())
                .add("records", new AbstractTable() {
                    @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                        return factory.builder().add("id", SqlTypeName.INTEGER).add("label", SqlTypeName.VARCHAR).build();
                    }
                });
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan(MIXED_SQL).toPlannedQuery();
        var sources = List.of(
                new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "a")), Constraint.EMPTY, List.of("id"), Optional.of(ice.selection())),
                new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lance_schema", "db", "records")), Constraint.EMPTY, List.of("id", "label"), Optional.of(lance.selection())));
        var schemas = new java.util.HashMap<String, byte[]>();
        var policies = new java.util.HashMap<String, PolicySnapshot>();
        for (var member : List.of(ice, lance)) {
            var declaration = member.selection().declaration().metadata();
            schemas.put(member.source().id(), org.pangrova.planner.substrait.NativeDatasetSchemaCompiler.compile(
                    declaration.typedColumns()).schema().toByteArray());
            var columns = new java.util.HashMap<String, Optional<String>>();
            declaration.columns().forEach(col -> columns.put(col, Optional.empty()));
            policies.put(member.source().id(), new PolicySnapshot(Optional.empty(), columns));
        }
        return new AuthorizedRelation(plan.serializeValidated(compiler), sources, plan.columnNames(),
                plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(), plan.isSplitIndependent(),
                schemas, policies, plan.serializeAuthorizedStageGraph(compiler, 1));
    }

}
