package org.pangrova.coordinator.generation;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Durable dispatch must separate a bounded retry from a failure no further attempt can resolve.
 */
class GenerationDispatchFailureClassificationTest {

    @Test
    void structuralReaderGapAndExpiredSnapshotEndTheJob() {
        assertThat(DurableGenerationDispatcher.isTerminalDispatchFailure(
                new GenerationSourceUnsupportedException("no qualified materialized reader"))).isTrue();
        assertThat(DurableGenerationDispatcher.isTerminalDispatchFailure(
                new SnapshotExpiredException("snapshot-1", "retained snapshot expired"))).isTrue();
    }

    @Test
    void absentEvidenceStillReturnsForTheNextBoundedAttempt() {
        assertThat(DurableGenerationDispatcher.isTerminalDispatchFailure(
                new GenerationSourceUnqualifiedException("source authority not yet promoted"))).isFalse();
        assertThat(DurableGenerationDispatcher.isTerminalDispatchFailure(
                new IllegalStateException("worker transport unavailable"))).isFalse();
    }

    @Test
    void unsupportedIsNotAFoldedIntoTheRetryableUnqualifiedType() {
        assertThat(new GenerationSourceUnsupportedException("structural"))
                .isNotInstanceOf(GenerationSourceUnqualifiedException.class);
    }
}
