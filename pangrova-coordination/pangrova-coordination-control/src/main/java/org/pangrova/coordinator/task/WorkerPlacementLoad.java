package org.pangrova.coordinator.task;

/** Local exact task counts and native/serialized-buffer grants for one Worker incarnation. */
record WorkerPlacementLoad(int prepared, int entered, long preparedBytes, long enteredBytes) {
    static final WorkerPlacementLoad EMPTY = new WorkerPlacementLoad(0, 0, 0, 0);

    WorkerPlacementLoad {
        if (prepared < 0 || entered < 0 || preparedBytes < 0 || enteredBytes < 0
                || (prepared == 0 && preparedBytes != 0) || (entered == 0 && enteredBytes != 0)) {
            throw new IllegalStateException("Issued Worker placement load underflow");
        }
        // The admitted total must also fit signed byte accounting.
        if (preparedBytes > Long.MAX_VALUE - enteredBytes) {
            throw new ArithmeticException("Issued Worker placement grant exceeds signed byte accounting");
        }
    }

    WorkerPlacementLoad prepare(long bytes) {
        return new WorkerPlacementLoad(Math.addExact(prepared, 1), entered,
                Math.addExact(preparedBytes, bytes), enteredBytes);
    }

    WorkerPlacementLoad enter(long bytes) {
        return new WorkerPlacementLoad(prepared - 1, Math.addExact(entered, 1),
                Math.subtractExact(preparedBytes, bytes), Math.addExact(enteredBytes, bytes));
    }

    WorkerPlacementLoad release(boolean wasEntered, long bytes) {
        return wasEntered
                ? new WorkerPlacementLoad(prepared, entered - 1,
                        preparedBytes, Math.subtractExact(enteredBytes, bytes))
                : new WorkerPlacementLoad(prepared - 1, entered,
                        Math.subtractExact(preparedBytes, bytes), enteredBytes);
    }
}
