package org.pangrova.table.api.maintenance;

import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;

import java.util.Objects;

/** One exact RUNNING-to-terminal maintenance authority transition. */
@Internal
public record MaintenanceRunTransition(TableMaintenanceRun expected, TableMaintenanceRun terminal) {
    public MaintenanceRunTransition {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(terminal, "terminal");
        if (expected.state() != MaintenanceRunState.RUNNING || terminal.state() == MaintenanceRunState.RUNNING
                || !sameIdentity(expected, terminal)
                || !terminal.details().entrySet().containsAll(expected.details().entrySet())) {
            throw new IllegalArgumentException("A terminal receipt must preserve the exact maintenance admission");
        }
    }

    /** A replay matches the original admission and terminal evidence, not a new completion timestamp. */
    public boolean matchesReplay(TableMaintenanceRun observed) {
        return observed != null && sameIdentity(expected, observed)
                && observed.state() == terminal.state()
                && observed.versionAfter().equals(terminal.versionAfter())
                && observed.details().equals(terminal.details());
    }

    /**
     * Verifies that a store acknowledgement belongs to this exact transition.
     * A newly applied receipt must match the proposed value, while an exact
     * replay preserves the original completion instant.
     */
    public TableMaintenanceRun requireConfirmedReceipt(Settlement settlement) {
        if (settlement == null || !(settlement.disposition() == MaintenanceRunDisposition.APPLIED
                ? terminal.equals(settlement.run()) : matchesReplay(settlement.run()))) {
            throw new TableControlException("Maintenance terminal acknowledgement does not match transition "
                    + expected.runId());
        }
        return settlement.run();
    }

    private static boolean sameIdentity(TableMaintenanceRun first, TableMaintenanceRun second) {
        return first.runId().equals(second.runId()) && first.tableId().equals(second.tableId())
                && first.operation() == second.operation() && first.mode().equals(second.mode())
                && first.versionBefore().equals(second.versionBefore()) && first.actor().equals(second.actor())
                && first.startedAt().equals(second.startedAt());
    }

    /** The persisted terminal receipt, including its original completion instant. */
    public record Settlement(MaintenanceRunDisposition disposition, TableMaintenanceRun run) {
        public Settlement {
            Objects.requireNonNull(disposition, "disposition");
            Objects.requireNonNull(run, "run");
            if (run.state() == MaintenanceRunState.RUNNING) {
                throw new IllegalArgumentException("A settlement receipt must be terminal");
            }
        }
    }
}
