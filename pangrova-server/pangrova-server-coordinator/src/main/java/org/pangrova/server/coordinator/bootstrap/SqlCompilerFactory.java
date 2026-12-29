package org.pangrova.server.coordinator.bootstrap;

import java.util.List;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannerContext;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.cost.CboConfig;
import org.pangrova.planner.cost.CostModelConfig;
import org.pangrova.planner.statistics.StatisticsCollector;

/** The managed planner obtains all table bindings from its authenticated Meta catalog. */
final class SqlCompilerFactory {

    private final MetadataBootstrap metadataBootstrap;
    private final org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator skipRatios;
    private final org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore indexMetadataStore;

    SqlCompilerFactory(MetadataBootstrap metadataBootstrap,
            org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator skipRatios,
            org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore indexMetadataStore) {
        this.metadataBootstrap = metadataBootstrap;
        this.skipRatios = skipRatios;
        this.indexMetadataStore = indexMetadataStore;
    }

    /** A dedicated Meta host resolves only selections admitted by its managed catalog. */
    SqlCompiler buildSqlCompiler(CatalogMetadataAuthority authority, MetaCatalogDeploymentProjection projection,
            MetaPlanningCatalog.Read read) {
        if (metadataBootstrap != null) {
            throw new IllegalStateException("Managed planning cannot mix catalog authorities");
        }
        return buildSqlCompiler().withSessionPlanner((session, ignored) -> {
            var catalog = new MetaPlanningCatalog(session, authority, projection, read);
            return new PangrovaPlanner(MetadataSchemaBuilder.buildPlanningRoot(session, catalog), path(session));
        });
    }

    private static List<String> path(ConnectorSession session) {
        return session.getCatalog().map(catalog -> session.getSchema()
                .map(schema -> List.of(catalog, schema)).orElse(List.of(catalog))).orElse(List.of(""));
    }

    /** Uses the installed metadata registry when one is available on this host. */
    SqlCompiler buildSqlCompiler() {
        SqlCompiler compiler = new SqlCompiler(new PangrovaPlanner(),
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        if (metadataBootstrap == null) {
            return compiler;
        }
        return compiler.withSessionPlanner(
                this::buildMetadataAwarePlanner);
    }

    private PangrovaPlanner buildMetadataAwarePlanner(
            org.pangrova.connector.api.session.ConnectorSession session, java.util.OptionalLong publicationRevision) {
        var readBindings = new org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver(
                metadataBootstrap.catalogRegistry(), session, metadataBootstrap.catalogRegistry().tableStatistics());
        var rootSchema = new MetadataSchemaBuilder(
                metadataBootstrap.metadataService(), metadataBootstrap.catalogRegistry())
                .buildRootSchema(session, readBindings);
        var stats = new StatisticsCollector(readBindings);
        var path = path(session);
        String tenantId = session.getProperties().get("tenant_id");
        org.pangrova.planner.cost.IndexCostFactor.IndexAvailabilityProvider indexAvailability =
                tenantId == null
                        ? (tableName, column) -> 0.0
                        : (tableName, column) -> skipRatios.skipRatio(tenantId, tableName, column);
        // Index-derived statistics are admitted only for an exactly published, non-deleting
        // snapshot; the provider itself stays conservative and returns an empty map otherwise.
        org.pangrova.planner.cost.IndexStatisticsProvider indexStatistics =
                indexMetadataStore == null || tenantId == null
                        ? null
                        : new org.pangrova.coordinator.indexing.IndexDerivedStatisticsProvider(
                                indexMetadataStore, tenantId,
                                table -> java.util.Optional.ofNullable(
                                        plannedSnapshotToken(session, readBindings, table)),
                                table -> snapshotAwareMetadata(readBindings, table));
        return new PangrovaPlanner(rootSchema, path,
                new PlannerContext(stats, null, null, null, CboConfig.DEFAULT, CostModelConfig.SSD_DEFAULT,
                        indexAvailability, indexStatistics));
    }

    /** The planner reads the same selected snapshot token the split fetcher will use. */
    private static String plannedSnapshotToken(org.pangrova.connector.api.session.ConnectorSession session,
            org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver readBindings,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table) {
        var selected = readBindings.resolve(table.catalog(), table.schema(), table.table()).orElse(null);
        var override = org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.snapshot(
                session, table.catalog(), table.schema(), table.table());
        return org.pangrova.coordinator.indexing.IndexAwareSplitFetcher.selectedSnapshotToken(
                selected, override.isPresent() ? override.getAsLong() : null);
    }

    private java.util.Optional<org.pangrova.connector.api.index.SnapshotAwareMetadata> snapshotAwareMetadata(
            org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver readBindings,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table) {
        try {
            return readBindings.snapshotAwareMetadata(table);
        } catch (RuntimeException unavailable) {
            return java.util.Optional.empty();
        }
    }

}
