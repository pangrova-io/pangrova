package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.execution.stage.binding.RetrievalGenerationIntent;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.execution.stage.enums.RetrievalSourceKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.retrieval.FullTextProducerRequirement;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;

import java.util.List;
import java.util.Optional;

/** Derives producer-only marker deferral from one exact selected live BM25 generation. */
final class LiveFullTextProducer {

    private static final String TEXT_SOURCE_PREFIX = "FULL_TEXT:";

    private LiveFullTextProducer() {}

    static Optional<FullTextProducerRequirement> requirement(PlanFragment fragment, QueryExecutionScope context) {
        var intent = exactTextIntent(context).orElse(null);
        if (intent == null) {
            return Optional.empty();
        }
        var source = selectedSource(fragment, context, intent).orElse(null);
        if (source == null) {
            return Optional.empty();
        }
        boolean hybrid = context.retrievalMerge().isPresent();
        if (hybrid && context.retrievalMerge().orElseThrow().sources().stream().noneMatch(candidate ->
                candidate.kind() == RetrievalSourceKind.FULL_TEXT
                        && candidate.sourceId().equals(intent.planSourceKey()))) {
            return Optional.empty();
        }
        String query = intent.invocationOptions().stream()
                .filter(option -> option.getName().equals("query_text") && option.getValue().hasStringValue())
                .map(option -> option.getValue().getStringValue()).filter(value -> !value.isBlank())
                .findFirst().orElse(null);
        String column = intent.planSourceKey().substring(TEXT_SOURCE_PREFIX.length());
        if (query == null || column.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(new FullTextProducerRequirement(
                List.of(source.catalogName(), source.schemaName(), source.tableName()), column, query, hybrid));
    }

    private static Optional<RetrievalGenerationIntent> exactTextIntent(QueryExecutionScope context) {
        if (context == null || context.writeConfig() != null) {
            return Optional.empty();
        }
        var intents = context.retrievalArtifacts().stream()
                .filter(intent -> CapabilityIdentities.matches(intent.capability(),
                        BuiltInCapabilityCatalog.bm25RetrievalPlanRef()))
                .toList();
        if (intents.size() != 1) {
            return Optional.empty();
        }
        var intent = intents.get(0);
        if (!intent.tenantId().equals(context.tenantId())
                || !GenerationOutputTypeIds.TEXT_INDEX.equals(intent.artifactType())
                || !intent.planSourceKey().startsWith(TEXT_SOURCE_PREFIX)) {
            return Optional.empty();
        }
        return Optional.of(intent);
    }

    private static Optional<SplitSourceDescriptor> selectedSource(PlanFragment fragment, QueryExecutionScope context,
                                                                   RetrievalGenerationIntent intent) {
        var sources = fragment.splitSources();
        // Output reducers have no physical scan and use the ordinary compiler.
        if (sources.size() != 1) {
            return Optional.empty();
        }
        var source = sources.get(0);
        if (source.relationAuthority().relation().metadataKind().isPresent()
                || !source.qualifiedName().equals(intent.sourceId())) {
            return Optional.empty();
        }
        var binding = source.readBinding().orElse(null);
        if (binding == null || binding.state() != ReadSnapshotState.SNAPSHOT
                || binding.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || binding.schemaIdentity().isEmpty() || binding.snapshotId().isEmpty()
                || binding.handle().incrementalRange().isPresent()
                || !Long.toString(binding.snapshotId().getAsLong()).equals(intent.sourceSnapshot())
                || !binding.sourceIdentity().equals(intent.sourceProof().selectedIdentity())
                || binding.physicalOwner().filter(owner ->
                        owner.identity().equals(intent.sourceProof().ownerIdentity())).isEmpty()) {
            return Optional.empty();
        }
        Long requestedSnapshot = context.snapshotOverrides().get(source.qualifiedName());
        if (requestedSnapshot != null && requestedSnapshot.longValue() != binding.snapshotId().getAsLong()) {
            return Optional.empty();
        }
        return Optional.of(source);
    }
}
