package org.pangrova.coordinator.query.execution.dispatch.dag.retrieval;

import org.pangrova.execution.stage.binding.RetrievalGenerationIntent;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.retrieval.RetrievalTopKSpec;

import java.util.OptionalInt;
import java.util.OptionalLong;

/** Work eligibility shared by optional artifact resolution and the final Native binding guard. */
final class RetrievalWorkBudget {
    private static final int MAX_IVF_PROBES = 4_096;

    private RetrievalWorkBudget() {}

    static boolean eligible(RetrievalGenerationIntent intent, long sourceObjects) {
        String capability = intent.capability().getCapabilityId();
        if (BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID.equals(capability)) {
            return filteredCandidates(intent, sourceObjects, intent.candidateLimit()).isPresent();
        }
        if (BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID.equals(capability)) {
            return boundedGraphSearch(intent, "ef_search");
        }
        if (BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capability)) {
            return boundedGraphSearch(intent, "search_list_size");
        }
        if (BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID.equals(capability)) {
            return intent.candidateLimit() <= RetrievalTopKSpec.MAX_CANDIDATE_ROWS
                    && integerOption(intent, "nprobes").stream()
                            .anyMatch(value -> value > 0 && value <= MAX_IVF_PROBES);
        }
        return true; // Do not turn mandatory non-vector capabilities into exact vector fallback.
    }

    static OptionalInt filteredCandidates(
            RetrievalGenerationIntent intent, long sourceObjects, int minimumCandidates) {
        OptionalLong option = integerOption(intent, "search_list_size");
        if (option.isEmpty() || sourceObjects <= 0 || minimumCandidates <= 0) {
            return OptionalInt.empty();
        }
        long perSource = option.getAsLong();
        // Division before multiplication makes the actual task-wide bound overflow-safe.
        if (perSource <= 0 || perSource > RetrievalTopKSpec.MAX_CANDIDATE_ROWS / sourceObjects) {
            return OptionalInt.empty();
        }
        int candidates = Math.toIntExact(perSource * sourceObjects);
        return candidates >= minimumCandidates ? OptionalInt.of(candidates) : OptionalInt.empty();
    }

    private static boolean boundedGraphSearch(RetrievalGenerationIntent intent, String parameter) {
        return integerOption(intent, parameter).stream().anyMatch(value ->
                value >= intent.candidateLimit() && value <= RetrievalTopKSpec.MAX_CANDIDATE_ROWS);
    }

    private static OptionalLong integerOption(RetrievalGenerationIntent intent, String name) {
        return intent.invocationOptions().stream()
                .filter(option -> option.getName().equals(name) && option.getValue().hasInt64Value())
                .mapToLong(option -> option.getValue().getInt64Value())
                .findFirst();
    }
}
