package org.pangrova.coordinator.generation;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.coordinator.generation.runtime.GenerationDispatchFailure;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Durable dispatch must separate a bounded retry from a failure no further attempt can resolve.
 */
class GenerationDispatchFailureClassificationTest {

    @Test
    void structuralReaderGapAndExpiredSnapshotEndTheJob() {
        assertThat(GenerationDispatchFailure.terminal(
                new GenerationSourceUnsupportedException("no qualified materialized reader"))).isPresent();
        assertThat(GenerationDispatchFailure.terminal(
                new SnapshotExpiredException("snapshot-1", "retained snapshot expired"))).isPresent();
    }

    @Test
    void normalAsyncCompletionPreservesTheOriginalTerminalCause() {
        var terminal = new GenerationSourceUnsupportedException("no qualified materialized reader");
        var wrapped = new java.util.concurrent.CompletionException(new java.util.concurrent.ExecutionException(terminal));
        assertThat(GenerationDispatchFailure.terminal(wrapped)).contains(terminal);
    }

    @Test
    void absentEvidenceStillReturnsForTheNextBoundedAttempt() {
        assertThat(GenerationDispatchFailure.terminal(
                new GenerationSourceUnqualifiedException("source authority not yet promoted"))).isEmpty();
        assertThat(GenerationDispatchFailure.terminal(
                new IllegalStateException("worker transport unavailable"))).isEmpty();
    }

    @Test
    void unsupportedIsNotAFoldedIntoTheRetryableUnqualifiedType() {
        assertThat(new GenerationSourceUnsupportedException("structural"))
                .isNotInstanceOf(GenerationSourceUnqualifiedException.class);
    }
}
