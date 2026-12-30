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
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.lance.LanceHistoricalReadFixture;
import org.pangrova.coordinator.feature.DatasetSdkSources.FixtureCatalog;
import org.pangrova.coordinator.feature.DatasetSdkSources.Selected;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.feature.DatasetSdkSources.createSource;
import static org.pangrova.coordinator.feature.DatasetSdkSources.logical;

/** Actual mixed-format version-vector metadata planning; not native/Flight/production route admission. */
class DatasetMixedRetainedSourcePlanningIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void mixedIcebergLanceJoinUsesExactHistoricalDeclarations() throws Exception {
        verifyMixed(warehouse);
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

    private static void verifyMixed(Path warehouse) throws Exception {
        verifyMixedCoverageBudget();
        Path icebergWarehouse = warehouse.resolve("iceberg");
        Path lanceWarehouse = warehouse.resolve("lance");
        java.nio.file.Files.createDirectories(icebergWarehouse);
        var directory = new org.pangrova.coordinator.testinfra.TestCatalogDeployments();
        directory.saveCatalogDescriptor(new CatalogDescriptor("lance_schema", CatalogType.CONNECTOR, "lance",
                CatalogState.ACTIVE, Map.of("warehouse", lanceWarehouse.toString()), "", Set.of("tenant-a")));
        directory.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                CatalogState.ACTIVE, Map.of("warehouse", icebergWarehouse.toString()), "", Set.of("tenant-a")));
        try (var sdk = new HadoopCatalog(new Configuration(), icebergWarehouse.toString());
                var lance = LanceHistoricalReadFixture.open(lanceWarehouse,
                        name -> CatalogExecutionBindingFactory.from(
                                directory.getCatalogDescriptor(name).orElseThrow()).toByteArray())) {
            sdk.createNamespace(Namespace.of("raw"));
            var iceberg = new IcebergMetadata(sdk, "lake");
            var iceManager = new IcebergSplitManager("lake", sdk, new IcebergExpressionToSubstrait(), iceberg);
            var registry = new CatalogRegistry(org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(), directory,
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
                verifyMixedPlanning(registry, first, second);
                lanceMetadata.validateReadBinding(lanceSession, selected);
                LanceHistoricalReadFixture.verifyHistoricalRows(identity.location());
            } finally {
                registry.shutdown();
            }
        }
    }

    private static final String MIXED_SQL = "SELECT a.id AS left_id, l.id AS right_id "
            + "FROM lake.raw.a a JOIN lance_schema.db.records l ON a.id=CAST(l.id AS BIGINT)";

    private static void verifyMixedPlanning(CatalogRegistry registry, Selected first, Selected second) {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var relation = compileMixed(first, second);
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
        assertThat(logical.sourceSnapshots()).containsExactlyInAnyOrderEntriesOf(
                Map.of("lake.raw.a", first.source().snapshot(), "lance_schema.db.records", "1"));
        assertThat(logical.normalizedPlanSha256()).isEqualTo(Sha256Digests.sha256Hex(relation.planBytes()));
        assertThat(relation.outputNames()).containsExactly("left_id", "right_id");
        assertThat(relation.requireReadPermissions()).hasSize(2);
        assertThat(b.owner()).isNotEqualTo(a.owner());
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
