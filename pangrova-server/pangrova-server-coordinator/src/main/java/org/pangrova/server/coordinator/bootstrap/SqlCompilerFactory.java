package org.pangrova.server.coordinator.bootstrap;

import java.util.List;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;

/** The managed planner obtains all table bindings from its authenticated Meta catalog. */
final class SqlCompilerFactory {

    private final MetadataBootstrap metadataBootstrap;

    SqlCompilerFactory(MetadataBootstrap metadataBootstrap) {
        this.metadataBootstrap = metadataBootstrap;
    }

    /** A dedicated Meta host resolves only selections admitted by its managed catalog. */
    SqlCompiler buildSqlCompiler(CatalogMetadataAuthority authority, MetaCatalogDeploymentProjection projection,
            MetaPlanningCatalog.Read read) {
        return buildSqlCompiler(authority, projection, read, (session, revision) -> java.util.Optional.empty());
    }

    SqlCompiler buildSqlCompiler(CatalogMetadataAuthority authority, MetaCatalogDeploymentProjection projection,
            MetaPlanningCatalog.Read read, java.util.function.BiFunction<ConnectorSession, java.util.OptionalLong,
                    java.util.Optional<org.pangrova.coordinator.materialization.MaterializationReadPins>> ownerPins) {
        if (metadataBootstrap != null) {
            metadataBootstrap.catalogRegistry().requireDeploymentOwner(projection);
        }
        return baseCompiler().withSessionPlanner((session, revision) -> {
            var pins = ownerPins.apply(session, revision);
            var catalog = new MetaPlanningCatalog(session, authority, projection, read, pins);
            var root = MetadataSchemaBuilder.buildPlanningRoot(session, catalog);
            if (pins.isEmpty()) return new PangrovaPlanner(root, path(session));
            var resolver = new org.pangrova.coordinator.dynamictable.DurableDynamicTableResolver(
                    pins.orElseThrow(), session.getCatalog().orElse(null), session.getSchema().orElse(null));
            var context = new org.pangrova.planner.analysis.PlannerContext(null, null,
                    new org.pangrova.planner.mv.DynamicTableRewriter(resolver), null);
            return new PangrovaPlanner(root, path(session), context);
        });
    }

    private static List<String> path(ConnectorSession session) {
        return session.getCatalog().map(catalog -> session.getSchema()
                .map(schema -> List.of(catalog, schema)).orElse(List.of(catalog))).orElse(List.of(""));
    }

    private static SqlCompiler baseCompiler() {
        return new SqlCompiler(new PangrovaPlanner(),
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
    }
}
