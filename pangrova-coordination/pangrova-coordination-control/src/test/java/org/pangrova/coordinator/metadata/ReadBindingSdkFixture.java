package org.pangrova.coordinator.metadata;

import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import javax.sql.DataSource;

import org.pangrova.query.api.enums.QueryState;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.security.api.identity.UserIdentity;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.persistence.catalog.postgresql.projection.PostgresTableProjectionRepository;
import org.pangrova.persistence.workflow.postgresql.projection.PostgresMetadataProjectionTransactions;
import org.pangrova.persistence.catalog.postgresql.synchronization.PostgresMetadataSyncRepository;

/** Actual migrated PG directory, production plugin loader and physical SDK commits. */
public final class ReadBindingSdkFixture implements AutoCloseable {
    public final Catalog sdk;
    public final DataSource dataSource;
    public final MetadataBootstrap bootstrap;
    public final QuerySession context = new QuerySession("bound-query",
            Map.of("catalog", "bound", "schema", "db"),
            new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH), "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
            new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
            java.util.Map.of(), false, java.util.OptionalLong.empty(),
            java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    public final ConnectorSession session = SessionContextConverter.toConnectorSession(context);
    private final PluginConnectorHandleFactory factory;

    public ReadBindingSdkFixture(Path warehouse) throws Exception {
        this(warehouse, SharedPostgresContainer.migratedDataSource("read_binding"));
    }

    /** The embedded qualification harness can supply its own isolated, fully migrated PostgreSQL database. */
    ReadBindingSdkFixture(Path warehouse, DataSource source) throws Exception {
        this(warehouse, source, new PostgresCatalogDeploymentRepository(source));
    }

    ReadBindingSdkFixture(Path warehouse, DataSource source, CatalogDeploymentRepository store) throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.toString());
        sdk = CatalogFactory.createCatalog(CatalogContext.create(options));
        factory = new PluginConnectorHandleFactory(ConnectorFactory.class.getClassLoader(),
                new SecretResolverRegistry(), ignored -> Optional.empty());
        try {
            sdk.createDatabase("db", false);
            dataSource = java.util.Objects.requireNonNull(source);
            store.saveCatalogDescriptor(new CatalogDescriptor("bound", CatalogType.CONNECTOR, "paimon",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString()), "", Set.of("tenant")));
            bootstrap = TestMetadataBootstrap.initialize(new PostgresTableStoreFactory().create(Optional.of(dataSource)),
                    store, new PostgresTableProjectionRepository(dataSource), new PostgresMetadataProjectionTransactions(dataSource),
                    new PostgresMetadataSyncRepository(dataSource), factory);
        } catch (Exception | Error failure) {
            close(factory::shutdown, failure);
            close(sdk::close, failure);
            throw failure;
        }
    }

    public FileStoreTable create(String name) throws Exception {
        return create("db", name);
    }

    /** Creates an actual SDK table with separate resolved namespace components. */
    public FileStoreTable create(String schema, String name) throws Exception {
        var id = Identifier.create(schema, name);
        sdk.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .option("bucket", "-1").option("file.format", "parquet").build(), false);
        return (FileStoreTable) sdk.getTable(id);
    }

    public static void write(FileStoreTable table, int rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (int row = 0; row < rows; row++) writer.write(GenericRow.of((long) row));
            commit.commit(writer.prepareCommit());
        }
    }

    public List<org.pangrova.connector.api.metadata.ConnectorSplit> splits(
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding,
            Map<String, Long> overrides) {
        return splits(binding, overrides, Optional.empty(), org.pangrova.connector.api.metadata.Constraint.EMPTY);
    }

    public List<org.pangrova.connector.api.metadata.ConnectorSplit> splits(
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding, Map<String, Long> overrides,
            Optional<QuerySession.SnapshotReadFence> fence, org.pangrova.connector.api.metadata.Constraint constraint) {
        var descriptor = new org.pangrova.planner.analysis.SplitSourceDescriptor(org.pangrova.planner.metadata.catalog.PlanningRelationAuthority.physical(new org.pangrova.connector.api.metadata.table.QualifiedTableName("bound", "db", binding.declaration().metadata().table().table())), constraint, binding.declaration().metadata().columns(), Optional.of(binding));
        var tracker = new org.pangrova.coordinator.task.CoordinatorTaskTracker();
        var state = new org.pangrova.query.lifecycle.QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(context.queryId()));
        var scoped = context.withQueryAuthority(authority);
        var admitted = fence.map(captured -> scoped.withSourceSnapshots(overrides).withSnapshotReadFence(captured))
                .orElse(scoped);
        var actor = SessionContextConverter.toConnectorSession(admitted, "bound", "db");
        try {
            authority.beginMetadata("bound", () -> bootstrap.catalogRegistry().getCatalog("bound").getMetadata(actor));
            return org.pangrova.coordinator.query.execution.split.SplitFetcher.fetchRawConnectorSplits(
                    List.of(descriptor), bootstrap.catalogRegistry(), overrides,
                    binding.declaration().metadata().columns(), admitted,
                    org.pangrova.connector.api.enums.FileGranularity.WHOLE_OBJECT);
        } finally {
            state.tryTransition(QueryState.CANCELLED);
            tracker.sealQueryIssuance(context.queryId());
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(context.queryId());
        }
    }

    @Override public void close() throws Exception {
        Throwable failure = close(bootstrap::shutdown, null);
        failure = close(factory::shutdown, failure);
        failure = close(sdk::close, failure);
        if (failure instanceof Error error) throw error;
        if (failure instanceof Exception error) throw error;
    }

    private static Throwable close(AutoCloseable component, Throwable pending) {
        try {
            component.close();
        } catch (Throwable failure) {
            if (pending == null) return failure;
            pending.addSuppressed(failure);
        }
        return pending;
    }
}
