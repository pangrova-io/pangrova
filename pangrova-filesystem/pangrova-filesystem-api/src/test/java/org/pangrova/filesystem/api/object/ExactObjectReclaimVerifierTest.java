package org.pangrova.filesystem.api.object;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.filesystem.api.object.enums.ExactDeleteFailure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectReclaimVerifierTest {
    @Test
    void checksEntireBoundedByteWindowIncludingEmptyObjects() throws Exception {
        byte[] bytes = new byte[200_000];
        var checks = new AtomicInteger();
        assertThat(ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), bytes.length,
                Sha256Digests.sha256Hex(bytes), checks::incrementAndGet)).isTrue();
        assertThat(checks.get()).isGreaterThan(4);
        assertThat(ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), bytes.length,
                "0".repeat(64), () -> {})).isFalse();
        assertThat(ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(new byte[0]), 0,
                Sha256Digests.sha256Hex(new byte[0]), () -> {})).isTrue();
    }

    @Test
    void readProgressCannotSubstituteForImmediateDeleteAuthority() throws Exception {
        var bytes = new byte[200_000];
        var progress = new AtomicInteger();
        var deletes = new AtomicInteger();
        var observations = new AtomicInteger();
        var revoked = new CancellationException("owner changed after digest");
        var owner = new ExactObjectReclaimVerifier.ReclaimOwner() {
            @Override public void run() { throw revoked; }
            @Override public void checkReadProgress() { progress.incrementAndGet(); }
        };
        assertThat(ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), bytes.length,
                Sha256Digests.sha256Hex(bytes), owner)).isTrue();
        assertThat(progress.get()).isGreaterThan(4);

        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(owner,
                deletes::incrementAndGet, failure -> ExactDeleteFailure.TERMINAL, () -> {
                    observations.incrementAndGet();
                    return ExactObjectAbsenceReason.NO_SUCH_VERSION;
                })).isSameAs(revoked);
        assertThat(deletes).hasValue(0);
        assertThat(observations).hasValue(0);
    }

    @Test
    void refusesIncompleteAndNonProgressingVerification() {
        byte[] bytes = new byte[2];
        String expected = Sha256Digests.sha256Hex(bytes);
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), 3, expected,
                () -> {})).isInstanceOf(EOFException.class);
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), 1, expected,
                () -> {})).isInstanceOf(IOException.class);
        var noProgress = new InputStream() {
            @Override public int read() { return 0; }
            @Override public int read(byte[] data, int offset, int length) { return 0; }
        };
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.matches(noProgress, 2, expected, () -> {}))
                .isInstanceOf(IOException.class);
    }

    @Test
    void uncertainDeletionCanSettleOnlyAnIndependentExactObservation() {
        var deletes = new AtomicInteger();
        var probes = new AtomicInteger();
        var checks = new AtomicInteger();
        var uncertain = new IllegalStateException("ordinary response loss");
        var result = ExactObjectReclaimVerifier.deleteAndConfirmAbsence(checks::incrementAndGet, () -> {
            deletes.incrementAndGet();
            throw uncertain;
        }, failure -> ExactDeleteFailure.AMBIGUOUS, () -> {
            probes.incrementAndGet();
            return ExactObjectAbsenceReason.NO_SUCH_VERSION;
        });
        assertThat(result).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
        assertThat(deletes).hasValue(1);
        assertThat(probes).hasValue(1);
        assertThat(checks).hasValue(3);
    }

    @Test
    void terminalDeletionDoesNotProbeAndFailedObservationPreservesUnknownResult() {
        var denied = new IllegalStateException("ordinary permission denial");
        var probes = new AtomicInteger();
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(() -> {}, () -> {
            throw denied;
        }, failure -> ExactDeleteFailure.TERMINAL, () -> {
            probes.incrementAndGet();
            return ExactObjectAbsenceReason.NO_SUCH_VERSION;
        })).isSameAs(denied);
        assertThat(probes).hasValue(0);

        var uncertain = new IllegalStateException("ordinary response loss");
        var observation = new IllegalStateException("object remains present");
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(() -> {}, () -> {
            throw uncertain;
        }, failure -> ExactDeleteFailure.AMBIGUOUS, () -> {
            throw observation;
        })).isSameAs(uncertain);
        assertThat(uncertain.getSuppressed()).containsExactly(observation);
    }

    @Test
    void ownerLossBeforeOrAfterObservationNeverReturnsTheReceipt() {
        var deletes = new AtomicInteger();
        var probes = new AtomicInteger();
        var retired = new CancellationException("owner revoked");
        var uncertain = new IllegalStateException("ordinary response loss");
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(() -> {
            if (deletes.get() > 0) throw retired;
        }, () -> {
            deletes.incrementAndGet();
            throw uncertain;
        }, failure -> ExactDeleteFailure.AMBIGUOUS, () -> {
            probes.incrementAndGet();
            return ExactObjectAbsenceReason.NO_SUCH_VERSION;
        })).isSameAs(retired);
        assertThat(retired.getSuppressed()).containsExactly(uncertain);
        assertThat(probes).hasValue(0);

        var afterProbe = new CancellationException("owner retired during observation");
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(() -> {
            if (probes.get() > 0) throw afterProbe;
        }, deletes::incrementAndGet, failure -> ExactDeleteFailure.TERMINAL, () -> {
            probes.incrementAndGet();
            return ExactObjectAbsenceReason.NO_SUCH_VERSION;
        })).isSameAs(afterProbe);
        assertThat(deletes).hasValue(2);
        assertThat(probes).hasValue(1);
    }

    @Test
    void preservesCallerCancellationAndThreadInterrupt() {
        var cancellation = new CancellationException("owner retired");
        var checks = new AtomicInteger();
        byte[] bytes = new byte[100_000];
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.matches(new ByteArrayInputStream(bytes), bytes.length,
                Sha256Digests.sha256Hex(bytes), () -> {
                    if (checks.incrementAndGet() == 2) throw cancellation;
                })).isSameAs(cancellation);
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> ExactObjectReclaimVerifier.checkpoint(() -> {}))
                    .isInstanceOf(CancellationException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
