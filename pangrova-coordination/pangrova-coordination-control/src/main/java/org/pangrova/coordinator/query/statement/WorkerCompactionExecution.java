package org.pangrova.coordinator.query.statement;

import java.util.Optional;

/** Borrowed serving operations, excluding installation, lease retirement and shutdown ownership. */
interface WorkerCompactionExecution {
    boolean qualifiesForScheduling(WorkerCompactionRunHost.Target target);

    Optional<WorkerCompactionRunHost.Outcome> execute(WorkerCompactionRunHost.Target target);
}
