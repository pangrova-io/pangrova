package org.pangrova.coordinator.feature;

import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real historical Iceberg selection, PostgreSQL deployment authority and persisted export page shape. */
class DatasetMaterializationSelectionIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void materializationUsesExactProtectedSelectionAndDeployment() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of("raw"));
            var tableId = TableIdentifier.of("raw", "events");
            var table = sdk.createTable(tableId,
                    new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var old = append(table, "old", 7L);
            var metadata = new IcebergMetadata(sdk, "lake");
            var realManager = new IcebergSplitManager("lake", sdk, new IcebergExpressionToSubstrait(), metadata);
            var observed = new RecordingSplitManager(realManager);
            var store = new PostgresCatalogDeploymentRepository(db);
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString()), "", Set.of("tenant-a"));
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)),
                    store, d -> new FixtureCatalog(d, metadata, observed), null, null);
            try {
                registry.register(descriptor);
                var actor = SessionContextConverter.toConnectorSession(new QuerySession("dataset-materialization",
                        Map.of(), new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH),
                        "tenant-a", Optional.empty(),
                        new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()),
                        "lake", "raw");
                var selected = select(metadata, actor, old);
                var relation = compile(selected);
                var latest = append(table, "new", 8L);
                assertThat(latest).isNotEqualTo(old);

                var deployment = RetainedCatalogDeployment.open(registry, "lake", "tenant-a");
                var splitPlanner = new SnapshotGenerationSplitPlanner(registry);
                var planner = new DurableTabularExportPlanner(splitPlanner, warehouse.resolve("artifacts").toString(),
                        registry);
                var definition = new DurableTabularExportPlanner.ExportDefinition(
                        "tenant-a", CatalogExportKind.TRAINING_DATASET, "lake", "raw", "dataset", 1,
                        "lake.raw.events", Sha256Digests.sha256Hex("fixture"), "dataset/fixture");
                var physical = selected.schemaIdentity().map(identity -> identity.tableIdentity())
                        .or(() -> selected.handle().tableIdentity()).orElseThrow();
                var source = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                        "lake.raw.events", Long.toString(old), physical.format(), physical.formatTableUuid(),
                        physical.location(), physical.schemaFingerprint());
                var hold = new org.pangrova.ai.control.feature.DatasetSourceHold(source, deployment.fingerprint(),
                        selected.sourceIdentity(), "fixture-owner");
                var members = List.of(new RetainedTrainingExportSources.Member(hold, actor, deployment));
                var prepared = planner.prepareRetained(definition, "owner", relation, members);
                assertThat(observed.selected).isSameAs(selected);
                assertThat(observed.boundCalls).isEqualTo(1);
                assertThat(observed.unboundCalls).isZero();
                assertThat(prepared.job().sourceSnapshot()).isEqualTo(Long.toString(old));
                assertThat(Sha256Digests.sha256Hex(prepared.storageAuthority().getCatalog().toByteArray()))
                        .isEqualTo(deployment.fingerprint());
                var pages = prepared.pages().stream().flatMap(page -> page.splits().stream()).toList();
                assertThat(pages).hasSize(1);
                var split = DataSplit.parseFrom(pages.get(0).canonicalSplitBytes());
                assertThat(split.getSourceId()).isEqualTo("lake.raw.events");
                assertThat(split.getSourceSnapshot()).isEqualTo(Long.toString(old));
                assertThat(split.getOpaqueLocation()).endsWith("/data/old.parquet");
                assertThat(split.getStartOffset()).isZero();

                // Another normal query selecting the new snapshot observes both real files.
                assertThat(splitPlanner.enumerateSelected(new QualifiedTableName("lake", "raw", "events"),
                        Long.toString(latest), actor, select(metadata, actor, latest), deployment)).hasSize(2);
                assertThatThrownBy(() -> planner.prepareRetained(definition, "owner",
                        compile(select(metadata, actor, latest)), members)).hasMessageContaining("retained source");

                // Change the durable catalog revision as the real SDK enumeration closes. The complete
                // local split result must still be refused, and the next call cannot reuse that old deployment.
                observed.afterClose = () -> store.saveCatalogDescriptor(new CatalogDescriptor(
                        descriptor.name(), descriptor.type(), descriptor.provider(), descriptor.state(),
                        descriptor.properties(), descriptor.comment(), descriptor.allowedTenants(),
                        descriptor.incarnationId(), 2));
                int before = observed.boundCalls;
                assertThatThrownBy(() -> planner.prepareRetained(definition, "owner", relation, members)).hasMessageContaining("catalog deployment changed");
                assertThat(observed.boundCalls).isEqualTo(before + 1);
                assertThatThrownBy(() -> planner.prepareRetained(definition, "owner", relation, members)).hasMessageContaining("catalog deployment changed");
                assertThat(observed.boundCalls).isEqualTo(before + 1);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static ConnectorReadSelection select(IcebergMetadata metadata, ConnectorSession actor, long snapshot) {
        var current = metadata.getTableHandle(actor, new SchemaTableName("raw", "events"));
        var identity = metadata.getTableIdentity(actor, current).orElseThrow();
        return metadata.bindReadWithIdentityCheck(actor, current, current.withTimeTravelSnapshot(
                Long.toString(snapshot)), observed -> assertThat(observed).contains(identity));
    }

    private static long append(Table table, String file, long value) throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + file + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }

    private static AuthorizedRelation compile(ConnectorReadSelection selected) {
        var root = CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema())
                .add("events", new AbstractTable() {
                    @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                        return factory.builder().add("id", SqlTypeName.BIGINT).build();
                    }
                });
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan("SELECT id FROM lake.raw.events").toPlannedQuery();
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "events")), Constraint.EMPTY, List.of("id"), Optional.of(selected));
        return new AuthorizedRelation(plan.serializeValidated(compiler), List.of(source), plan.columnNames(),
                plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(), plan.isSplitIndependent(),
                Map.of(source.qualifiedName(), NativeDatasetSchemaCompiler.compile(
                        selected.declaration().metadata().typedColumns()).schema().toByteArray()),
                Map.of(source.qualifiedName(), new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()))),
                plan.serializeAuthorizedStageGraph(compiler, 1));
    }

    private static final class RecordingSplitManager implements ConnectorSplitManager {
        private final ConnectorSplitManager delegate;
        private int boundCalls;
        private int unboundCalls;
        private ConnectorReadSelection selected;
        private Runnable afterClose = () -> { };

        private RecordingSplitManager(ConnectorSplitManager delegate) { this.delegate = delegate; }

        @Override public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession actor,
                ConnectorTableHandle table, DynamicFilter filter, Constraint constraint) {
            unboundCalls++;
            return delegate.getSplits(transaction, actor, table, filter, constraint);
        }

        @Override public ConnectorSplitSource getBoundSplits(ConnectorTransactionHandle transaction,
                ConnectorSession actor, ConnectorMetadata metadata, ConnectorReadSelection selection,
                DynamicFilter filter, Constraint constraint, SplitPlanningBudget budget) {
            boundCalls++;
            selected = selection;
            var actual = delegate.getBoundSplits(transaction, actor, metadata, selection, filter, constraint, budget);
            return new ConnectorSplitSource() {
                @Override public List<org.pangrova.connector.api.metadata.ConnectorSplit> getNextBatch(int maxSize) {
                    return actual.getNextBatch(maxSize);
                }
                @Override public boolean isFinished() { return actual.isFinished(); }
                @Override public void close() {
                    actual.close();
                    afterClose.run();
                }
            };
        }
    }

    private static final class FixtureCatalog implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final ConnectorMetadata metadata;
        private final ConnectorSplitManager splitManager;
        private CatalogState state = CatalogState.ACTIVE;

        private FixtureCatalog(CatalogDescriptor descriptor, ConnectorMetadata metadata, ConnectorSplitManager manager) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.splitManager = manager;
        }

        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata; }
        @Override public ConnectorSplitManager getSplitManager() { return splitManager; }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { throw new UnsupportedOperationException(); }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
    }
}
