package org.pangrova.server.coordinator.bootstrap;

import java.util.List;

import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.coordinator.materialization.KernelMaterializedViewRewriteCatalog;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.PlannerContext;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.cost.CboConfig;
import org.pangrova.planner.cost.CostModelConfig;
import org.pangrova.planner.mv.DynamicTableRewriter;
import org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver;
import org.pangrova.coordinator.materialization.PlanningMaterializations;
import org.pangrova.planner.statistics.StatisticsCollector;
import org.pangrova.security.api.authorization.AccessControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds the SQL compiler and its metadata-aware planner: catalog statistics, the materialized-view
 * registry (recovered from the metadata store), and the plan-result cache. Extracted from
 * QueryBootstrap to keep bootstrap wiring under the 500-line quality gate.
 */
final class SqlCompilerFactory {

    private static final Logger LOG = LoggerFactory.getLogger(SqlCompilerFactory.class);

    private final CoordinatorBootstrapConfig config;
    private final MetadataBootstrap metadataBootstrap;
    private final org.pangrova.materialization.usecase.ReaderPinLeases readerPins;
    private final AccessControl accessControl;
    private final org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator skipRatios;

    SqlCompilerFactory(CoordinatorBootstrapConfig config, MetadataBootstrap metadataBootstrap,
            org.pangrova.materialization.usecase.ReaderPinLeases readerPins,
            AccessControl accessControl,
            org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator skipRatios) {
        this.config = config;
        this.metadataBootstrap = metadataBootstrap;
        this.readerPins = readerPins;
        this.accessControl = accessControl;
        this.skipRatios = skipRatios;
    }

    /**
     * Builds the compiler. Without a metadata bootstrap the planner has no catalog schema, so it
     * falls back to a bare planner that can still parse and convert but cannot resolve tables.
     */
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
        var path = session.getCatalog().map(catalog -> session.getSchema()
                .map(schema -> List.of(catalog, schema)).orElse(List.of(catalog))).orElse(List.of(""));
        String tenantId = session.getProperties().get("tenant_id");
        org.pangrova.planner.cost.IndexCostFactor.IndexAvailabilityProvider indexAvailability =
                tenantId == null
                        ? (tableName, column) -> 0.0
                        : (tableName, column) -> skipRatios.skipRatio(tenantId, tableName, column);
        // A retained physical vector must not resolve or pin a substitute publication.
        if (PlanningSnapshotSelectors.hasExactSourceScope(session)) {
            return new PangrovaPlanner(rootSchema, path,
                    new PlannerContext(stats, null, null, null, CboConfig.DEFAULT,
                            CostModelConfig.SSD_DEFAULT, indexAvailability, null));
        }
        DynamicTableRewriter dynamicTableRewriter = null;
        var catalog = metadataBootstrap.materializationCatalog();
        var publications = catalog == null ? null
                : PlanningMaterializations.forSession(catalog, session, "default", publicationRevision);
        var pinner = readerPin(session);
        if (publications != null) {
            dynamicTableRewriter = new DynamicTableRewriter(new DurableDynamicTableResolver(
                    publications, session.getCatalog().orElse(null), session.getSchema().orElse(null), pinner),
                    DynamicTableRewriter.isInternalExecution(session));
        }
        var mvCatalog = KernelMaterializedViewRewriteCatalog.create(publications, session, accessControl,
                java.time.Instant.now(), pinner).orElse(null);
        return new PangrovaPlanner(rootSchema, path,
                new PlannerContext(stats, mvCatalog,
                        dynamicTableRewriter, null, CboConfig.DEFAULT, CostModelConfig.SSD_DEFAULT,
                        indexAvailability, null));
    }

    /** Leases every published generation this admitted query resolves for execution. */
    private java.util.function.Consumer<
            org.pangrova.materialization.api.port.PublishedMaterialization> readerPin(
                    org.pangrova.connector.api.session.ConnectorSession session) {
        return new org.pangrova.coordinator.materialization.MaterializationReadPin(
                java.util.Optional.ofNullable(readerPins), session);
    }

}
