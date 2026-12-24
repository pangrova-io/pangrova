package org.pangrova.worker.task.admission;

import org.pangrova.worker.enums.ControlEpochFenceReason;
import org.pangrova.worker.exception.ControlEpochFenceException;

import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Worker admission fence for the authenticated cluster-control term. */
final class ControlEpochFence {

    private static final long UNARMED = 0;

    private final AtomicBoolean required = new AtomicBoolean(false);
    private final AtomicLong controlEpoch = new AtomicLong(UNARMED);

    void requireHandshake() {
        required.set(true);
    }

    void observe(long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("Control epoch must be positive: " + epoch);
        }
        controlEpoch.accumulateAndGet(epoch, Math::max);
    }

    /** A stale authenticated reply may not establish recovery of current membership. */
    void observeAcknowledged(long epoch) {
        observe(epoch);
        long confirmed = controlEpoch.get();
        if (epoch != confirmed) throw mismatch(epoch, confirmed);
    }

    void verify(Long taskEpoch) {
        if (!required.get()) {
            return;
        }
        long expected = controlEpoch.get();
        if (expected == UNARMED) {
            throw rejected(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY,
                    "Worker has not completed a control-epoch handshake");
        }
        if (taskEpoch == null) {
            throw rejected(ControlEpochFenceReason.MISSING_EPOCH,
                    "Task submission is missing control_epoch; expected " + expected);
        }
        if (taskEpoch <= 0) {
            throw rejected(ControlEpochFenceReason.INVALID_EPOCH,
                    "Task control_epoch must be positive: " + taskEpoch);
        }
        if (taskEpoch != expected) {
            throw mismatch(taskEpoch, expected);
        }
        long confirmed = controlEpoch.get();
        if (taskEpoch != confirmed) {
            throw mismatch(taskEpoch, confirmed);
        }
    }

    OptionalLong currentEpoch() {
        long epoch = controlEpoch.get();
        return epoch == UNARMED ? OptionalLong.empty() : OptionalLong.of(epoch);
    }

    /** Cleanup of an already matched exact identity cannot admit work or restore its owner. */
    void verifyExistingCleanup(Long targetEpoch) {
        if (!required.get()) return;
        long observed = controlEpoch.get();
        if (observed == UNARMED) {
            throw rejected(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY,
                    "Worker has not completed a control-epoch handshake");
        }
        if (targetEpoch == null || targetEpoch <= 0) {
            throw rejected(ControlEpochFenceReason.INVALID_EPOCH,
                    "Exact cleanup identity requires a positive control epoch");
        }
        if (targetEpoch > observed) throw mismatch(targetEpoch, observed);
    }

    private static ControlEpochFenceException mismatch(long actual, long expected) {
        ControlEpochFenceReason reason = actual > expected
                ? ControlEpochFenceReason.EPOCH_AHEAD
                : ControlEpochFenceReason.EPOCH_MISMATCH;
        return rejected(reason,
                "Task control_epoch " + actual
                        + " does not match Worker control-plane epoch " + expected);
    }

    private static ControlEpochFenceException rejected(
            ControlEpochFenceReason reason, String message) {
        return new ControlEpochFenceException(reason, message);
    }
}
