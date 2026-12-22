package org.pangrova.filesystem.api.object;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.function.Function;
import java.util.function.Supplier;
import org.pangrova.filesystem.api.object.enums.ExactDeleteFailure;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;

/** Common bounded byte verification and live owner checkpoints for existing exact reclaim. */
@Internal
public final class ExactObjectReclaimVerifier {
    private static final int BUFFER_BYTES = 64 * 1024;

    private ExactObjectReclaimVerifier() { }

    /**
     * A reclaim owner may coalesce read-progress checks, but its Runnable always performs the
     * immediate authority check used at provider and receipt boundaries.
     */
    public interface ReclaimOwner extends Runnable {
        /** Checks authority periodically during read-only digest streaming. */
        void checkReadProgress();
    }

    private static Runnable readProgress(Runnable owner) {
        return owner instanceof ReclaimOwner reclaim ? reclaim::checkReadProgress : owner;
    }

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


    /**
     * Once exact byte verification has completed, issue the authorized delete at most once and
     * independently confirm exact absence. An ambiguous response may be reconciled, never replayed.
     * No positive receipt can cross an owner loss, and a failed confirmation preserves the original
     * uncertain mutation outcome.
     */
    public static ExactObjectAbsenceReason deleteAndConfirmAbsence(Runnable requireOwner, Runnable delete,
            Function<RuntimeException, ExactDeleteFailure> classify, Supplier<ExactObjectAbsenceReason> confirm) {
        Objects.requireNonNull(delete, "delete");
        Objects.requireNonNull(classify, "classify");
        Objects.requireNonNull(confirm, "confirm");
        checkpoint(requireOwner);
        RuntimeException uncertain = null;
        try {
            delete.run();
        } catch (RuntimeException failure) {
            ExactDeleteFailure disposition = classify.apply(failure);
            if (disposition == ExactDeleteFailure.AMBIGUOUS) {
                uncertain = failure;
            } else if (disposition != ExactDeleteFailure.EXACT_ABSENCE) {
                throw failure;
            }
        }
        checkpointAfterDelete(requireOwner, uncertain);
        ExactObjectAbsenceReason absence;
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

    /**
     * Verifies a positive historical version through a sequence of joined bounded responses.
     * The provider owns each exact response's version/length checks, and classifies any initial
     * absence before opening its body. Later incomplete observations cannot become success.
     */
    public static boolean matchesRanges(long sizeBytes, String expectedSha256,
            ExactObjectRangeTransfer.RangeInput reader, Runnable requireOwner) throws IOException {
        if (sizeBytes <= 0 || !Sha256Digests.isSha256Hex(expectedSha256)) {
            throw new IllegalArgumentException("Invalid exact object byte receipt");
        }
        Runnable progress = readProgress(requireOwner);
        String observed = ExactObjectRangeTransfer.streamRangesTo(sizeBytes, ExactObjectRangeTransfer.MAX_RANGE_BYTES,
                reader, OutputStream.nullOutputStream(), ignored -> {}, ignored -> {},
                () -> checkpoint(progress));
        return Sha256Digests.equalSha256(observed, expectedSha256);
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
        Runnable progress = readProgress(requireOwner);
        while (true) {
            checkpoint(progress);
            int count = source.read(buffer);
            checkpoint(progress);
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
