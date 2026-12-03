package org.pangrova.coordinator.exception;

import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.io.Serial;
import java.util.UUID;

/** A confirmed terminal operation has a separate post-settlement observer failure. */
public final class MaintenancePostSettlementException extends TableControlException {
    @Serial
    private static final long serialVersionUID = 1L;

    private final UUID runId;
    private final MaintenanceRunState terminalState;

    /** Preserves the durable terminal maintenance outcome when a later observer fails. */
    public MaintenancePostSettlementException(TableMaintenanceRun run, String observer, RuntimeException cause) {
        super("Maintenance run " + run.runId() + " is durably " + run.state()
                + "; " + observer + " failed. Inspect the confirmed run before retrying.", cause);
        this.runId = run.runId();
        this.terminalState = run.state();
    }

    public UUID runId() {
        return runId;
    }

    public MaintenanceRunState terminalState() {
        return terminalState;
    }
}
