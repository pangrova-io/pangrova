package org.pangrova.coordinator.feature;

import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.ResolvedRetrievalGeneration;
import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.generation.api.dependency.GenerationDependencySet;

import java.util.Objects;
import java.util.Optional;

/**
 * Resolves the exact published generation template of one frozen retrieval intent. The query
 * execution owner freezes the intent from its own planner identity and the published generation
 * owner resolves the immutable template; absent or mismatched publication stays fail-closed.
 */
@FunctionalInterface
public interface FeatureExportRetrievalGenerations {

    Optional<ResolvedRetrievalGeneration> resolve(RetrievalGenerationIntent frozenIntent);

    /** Resolves complete published physical-index generations through the existing publication owner. */
    static FeatureExportRetrievalGenerations published(PublishedGenerationBindingResolver publications) {
        Objects.requireNonNull(publications, "published retrieval generation resolver");
        return intent -> publications.resolveCompleteTemplate(
                        new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                                intent.tenantId(), intent.artifactId(), intent.artifactType(),
                                intent.generation(), intent.sourceId(), intent.sourceSnapshot(),
                                GenerationSourceCoverage.COMPLETE_GENERATION,
                                Optional.of(GenerationDependencySet.nativeSourceSnapshot(
                                        intent.sourceId(), intent.sourceSnapshot(), intent.sourceProof()))))
                .map(complete -> new ResolvedRetrievalGeneration(intent,
                        complete.template().binding(), complete.sourceObjectCount(),
                        complete.template().rowCount()));
    }
}
