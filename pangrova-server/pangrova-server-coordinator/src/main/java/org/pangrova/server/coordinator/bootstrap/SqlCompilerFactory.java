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
        if (metadataBootstrap != null) {
            metadataBootstrap.catalogRegistry().requireDeploymentOwner(projection);
        }
        return baseCompiler().withSessionPlanner((session, ignored) -> {
            var catalog = new MetaPlanningCatalog(session, authority, projection, read);
            return new PangrovaPlanner(MetadataSchemaBuilder.buildPlanningRoot(session, catalog), path(session));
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
