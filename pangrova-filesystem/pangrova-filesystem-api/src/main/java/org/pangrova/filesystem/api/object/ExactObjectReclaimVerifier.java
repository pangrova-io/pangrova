package org.pangrova.filesystem.api.object;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.function.Function;
import java.util.function.Supplier;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectReclaimEvidence.AbsenceReason;

/** Common bounded byte verification and live owner checkpoints for existing exact reclaim. */
@Internal
public final class ExactObjectReclaimVerifier {
    private static final int BUFFER_BYTES = 64 * 1024;

    private ExactObjectReclaimVerifier() { }

    /** Stops the current operation on owner loss or thread cancellation, without clearing interruption. */
    public static void checkpoint(Runnable requireOwner) {
        Objects.requireNonNull(requireOwner, "requireOwner");
        requireNotInterrupted();
        requireOwner.run();
        requireNotInterrupted();
    }

    private static void requireNotInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("Exact object reclaim cancelled");
        }
    }

    /** Failure classification belongs solely to the provider that issued the exact deletion. */
    public enum DeleteFailure {
        EXACT_ABSENCE, AMBIGUOUS, TERMINAL
    }

    /**
     * Once exact byte verification has completed, issue the authorized delete at most once and
     * independently confirm exact absence. An ambiguous response may be reconciled, never replayed.
     * No positive receipt can cross an owner loss, and a failed confirmation preserves the original
     * uncertain mutation outcome.
     */
    public static AbsenceReason deleteAndConfirmAbsence(Runnable requireOwner, Runnable delete,
            Function<RuntimeException, DeleteFailure> classify, Supplier<AbsenceReason> confirm) {
        Objects.requireNonNull(delete, "delete");
        Objects.requireNonNull(classify, "classify");
        Objects.requireNonNull(confirm, "confirm");
        checkpoint(requireOwner);
        RuntimeException uncertain = null;
        try {
            delete.run();
        } catch (RuntimeException failure) {
            DeleteFailure disposition = classify.apply(failure);
            if (disposition == DeleteFailure.AMBIGUOUS) {
                uncertain = failure;
            } else if (disposition != DeleteFailure.EXACT_ABSENCE) {
                throw failure;
            }
        }
        checkpointAfterDelete(requireOwner, uncertain);
        AbsenceReason absence;
        try {
            absence = Objects.requireNonNull(confirm.get(), "exact absence");
        } catch (RuntimeException failure) {
            RuntimeException unresolved = failure;
            if (uncertain != null) {
                if (uncertain != failure) uncertain.addSuppressed(failure);
                unresolved = uncertain;
            }
            checkpointAfterDelete(requireOwner, unresolved);
            throw unresolved;
        }
        checkpointAfterDelete(requireOwner, uncertain);
        return absence;
    }

    private static void checkpointAfterDelete(Runnable requireOwner, RuntimeException prior) {
        try {
            checkpoint(requireOwner);
        } catch (RuntimeException | Error failure) {
            if (prior != null && prior != failure) failure.addSuppressed(prior);
            throw failure;
        }
    }

    /** The caller owns the already version/length-checked stream and closes it on every outcome. */
    public static boolean matches(InputStream source, long sizeBytes, String expectedSha256, Runnable requireOwner)
            throws IOException {
        Objects.requireNonNull(source, "source");
        if (sizeBytes < 0 || !Sha256Digests.isSha256Hex(expectedSha256)) {
            throw new IllegalArgumentException("Invalid exact object byte receipt");
        }
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[BUFFER_BYTES];
        long remaining = sizeBytes;
        while (true) {
            checkpoint(requireOwner);
            int count = source.read(buffer);
            checkpoint(requireOwner);
            if (count == -1) {
                if (remaining != 0) throw new EOFException("Exact object verification ended early");
                return Sha256Digests.equalSha256(HexFormat.of().formatHex(digest.digest()), expectedSha256);
            }
            if (count <= 0 || count > remaining) {
                throw new IOException("Exact object verification returned an invalid byte count");
            }
            remaining -= count;
            digest.update(buffer, 0, count);
        }
    }
}
