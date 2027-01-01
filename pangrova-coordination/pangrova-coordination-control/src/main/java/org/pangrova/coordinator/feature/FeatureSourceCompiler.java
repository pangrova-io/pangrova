package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;
import java.util.Map;
import java.util.Objects;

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

    /**
     * Compiles one export source with the exact frozen retrieval generation intents the
     * planner/execution owner proved for that same compiled relation. The default carries no
     * frozen intent, so non-exact retrieval remains fail-closed.
     */
    default CompiledSource compileForExport(String sql, QuerySession actor,
            Map<QualifiedTableName, ConnectorReadSelection> selectedSources,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        return new CompiledSource(compile(sql, actor, selectedSources, metadataOnlyDeployments), List.of());
    }

    /** Only the Dataset history pipeline can consume the authenticated metadata-only binding. */
    default CompiledSource compileHistory(String sql, QuerySession actor, QualifiedTableName name,
            org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeHistoryBase base) {
        throw new UnsupportedOperationException("An admitted history compiler is required");
    }

    /** Exact compiled relation plus the retrieval generation intents frozen for its stages. */
    record CompiledSource(AuthorizedRelation relation, List<RetrievalGenerationIntent> frozenRetrievals) {
        public CompiledSource {
            Objects.requireNonNull(relation, "relation");
            frozenRetrievals = List.copyOf(frozenRetrievals);
        }
    }
}
