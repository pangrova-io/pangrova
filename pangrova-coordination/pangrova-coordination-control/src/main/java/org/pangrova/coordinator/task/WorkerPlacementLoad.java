package org.pangrova.coordinator.task;

import java.util.ArrayList;
import java.util.List;

import org.pangrova.coordinator.worker.PreparedWorkerGrants;

/** Local exact task counts and native/serialized-buffer grants for one Worker incarnation. */
record WorkerPlacementLoad(int prepared, int entered, long preparedBytes, long enteredBytes,
                           List<PreparedWorkerGrants.Attempt> preparedAttempts) {
    static final WorkerPlacementLoad EMPTY = new WorkerPlacementLoad(0, 0, 0, 0, List.of());

    WorkerPlacementLoad {
        preparedAttempts = List.copyOf(preparedAttempts);
        if (prepared < 0 || entered < 0 || preparedBytes < 0 || enteredBytes < 0
                || preparedAttempts.size() != prepared
                || (prepared == 0 && preparedBytes != 0) || (entered == 0 && enteredBytes != 0)) {
            throw new IllegalStateException("Issued Worker placement load underflow");
        }
        // The admitted total must also fit signed byte accounting.
        if (preparedBytes > Long.MAX_VALUE - enteredBytes) {
            throw new ArithmeticException("Issued Worker placement grant exceeds signed byte accounting");
        }
    }

    WorkerPlacementLoad prepare(long bytes, PreparedWorkerGrants.Attempt attempt) {
        var next = new ArrayList<>(preparedAttempts);
        if (next.contains(attempt)) throw new IllegalStateException("Prepared Worker grant is already present");
        next.add(attempt);
        return new WorkerPlacementLoad(Math.addExact(prepared, 1), entered,
                Math.addExact(preparedBytes, bytes), enteredBytes, next);
    }

    WorkerPlacementLoad enter(long bytes, PreparedWorkerGrants.Attempt attempt) {
        return new WorkerPlacementLoad(prepared - 1, Math.addExact(entered, 1),
                Math.subtractExact(preparedBytes, bytes), Math.addExact(enteredBytes, bytes), without(attempt));
    }

    WorkerPlacementLoad release(boolean wasEntered, long bytes, PreparedWorkerGrants.Attempt attempt) {
        return wasEntered
                ? new WorkerPlacementLoad(prepared, entered - 1,
                        preparedBytes, Math.subtractExact(enteredBytes, bytes), preparedAttempts)
                : new WorkerPlacementLoad(prepared - 1, entered,
                        Math.subtractExact(preparedBytes, bytes), enteredBytes, without(attempt));
    }

    private List<PreparedWorkerGrants.Attempt> without(PreparedWorkerGrants.Attempt attempt) {
        var next = new ArrayList<>(preparedAttempts);
        if (!next.remove(attempt)) throw new IllegalStateException("Original prepared Worker grant is absent");
        return next;
    }
}
