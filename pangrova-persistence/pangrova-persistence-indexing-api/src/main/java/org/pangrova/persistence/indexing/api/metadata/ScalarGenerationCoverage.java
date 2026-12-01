package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Observation of one active scalar publication's metadata, not proof of physical artifact health. */
@Experimental
public record ScalarGenerationCoverage(State state, Optional<Map<String, Long>> indexedRows) {

    public enum State { VERIFIED, INCONSISTENT, OBSERVATION_CHANGED }

    public ScalarGenerationCoverage {
        Objects.requireNonNull(state, "state");
        indexedRows = Objects.requireNonNull(indexedRows, "indexedRows").map(Map::copyOf);
        if ((state == State.VERIFIED && indexedRows.isEmpty())
                || (state == State.OBSERVATION_CHANGED && indexedRows.isPresent())
                || indexedRows.stream().flatMap(rows -> rows.values().stream()).anyMatch(count -> count < 0)) {
            throw new IllegalArgumentException("Invalid scalar coverage observation");
        }
    }

    public static ScalarGenerationCoverage changed() {
        return new ScalarGenerationCoverage(State.OBSERVATION_CHANGED, Optional.empty());
    }

    /** Known positive file row counts must agree; zero may mean unavailable source statistics. */
    public boolean verifiesSelectedMembers(Map<String, Long> selectedRows) {
        return state == State.VERIFIED && indexedRows.orElseThrow().entrySet().stream().allMatch(entry -> {
            var expected = selectedRows.get(entry.getKey());
            return expected != null && (expected == 0 || expected.equals(entry.getValue()));
        });
    }

    /** Complete immutable membership as well as structurally consistent publication metadata. */
    public boolean verifiesExactCoverage(Map<String, Long> selectedRows) {
        return verifiesSelectedMembers(selectedRows) && indexedRows.orElseThrow().size() == selectedRows.size();
    }
}
