package org.pangrova.testing.integration.e2e.shuffle;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.exception.SqlExecutionException;

import java.util.ArrayList;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FailedPhysicalQueryDrainTest {
    @Test
    void successDoesNotInvokeFailureCleanup() {
        int result = FailedPhysicalQueryDrain.execute(() -> 17, Set.of("previous"),
                () -> { throw new AssertionError("query enumeration is unnecessary"); },
                ignored -> { throw new AssertionError("failure cleanup is unnecessary"); });
        assertThat(result).isEqualTo(17);
    }

    @Test
    void cleanupWaitsOnlyForTheNewExactQueryAndPreservesTheOriginalFailure() {
        var failure = new SqlExecutionException("SELECT 1", "fixture SQL failed");
        var waited = new ArrayList<String>();
        assertThatThrownBy(() -> FailedPhysicalQueryDrain.execute(() -> { throw failure; },
                Set.of("previous"), () -> Set.of("previous", "new"), waited::add))
                .isSameAs(failure);
        assertThat(waited).containsExactly("new");
        assertThat(failure.getSuppressed()).isEmpty();
    }

    @Test
    void ambiguousOrAbsentIdentityDoesNotDrainAnUnrelatedQuery() {
        var waited = new ArrayList<String>();
        var ambiguous = new SqlExecutionException("SELECT 1", "fixture SQL failed");
        assertThatThrownBy(() -> FailedPhysicalQueryDrain.execute(() -> { throw ambiguous; },
                Set.of("previous"), () -> Set.of("previous", "new", "other"), waited::add))
                .isSameAs(ambiguous);
        assertThat(waited).isEmpty();
        assertThat(ambiguous.getSuppressed()).singleElement().satisfies(
                error -> assertThat(error).hasMessageContaining("Cannot attribute failed SQL"));
        var absent = new SqlExecutionException("SELECT 1", "fixture SQL failed before query submission");
        assertThatThrownBy(() -> FailedPhysicalQueryDrain.execute(() -> { throw absent; },
                Set.of("previous"), () -> Set.of("previous"), waited::add)).isSameAs(absent);
        assertThat(waited).isEmpty();
        assertThat(absent.getSuppressed()).isEmpty();
    }

    @Test
    void unavailableDrainIsRecordedAsSuppressedEvidence() {
        var failure = new SqlExecutionException("SELECT 1", "fixture SQL failed");
        var cleanup = new IllegalStateException("exact Worker has not drained");
        assertThatThrownBy(() -> FailedPhysicalQueryDrain.execute(() -> { throw failure; },
                Set.of(), () -> Set.of("new"), queryId -> {
                    throw cleanup;
                })).isSameAs(failure);
        assertThat(failure.getSuppressed()).containsExactly(cleanup);
    }
}
