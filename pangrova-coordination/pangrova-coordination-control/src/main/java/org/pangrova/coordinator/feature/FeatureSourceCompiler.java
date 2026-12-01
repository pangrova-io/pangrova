package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.Map;

/** Trusted process-injected access to the sole authenticated SQL compilation pipeline. */
@FunctionalInterface
public interface FeatureSourceCompiler {
    /** Compiles read-only SQL with the current principal's authorization, masks and row filters. */
    AuthorizedRelation compile(String sql, QuerySession actor,
            Map<QualifiedTableName, ConnectorReadSelection> selectedSources,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments);

    /** Ordinary public compilation uses the same owner with no private selected vector. */
    default AuthorizedRelation compile(String sql, QuerySession actor) {
        return compile(sql, actor, Map.of(), Map.of());
    }
}
