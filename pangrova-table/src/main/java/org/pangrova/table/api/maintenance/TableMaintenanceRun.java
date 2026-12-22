package org.pangrova.table.api.maintenance;

import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;

import org.pangrova.table.api.ownership.TableControlRecord;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * One maintenance attempt against a controlled table.
 *
 * <p>The run is keyed by {@code tableId}, not by name, so history cannot be
 * attributed to a table that was later recreated under the same name. A run
 * records the version observed before execution; a LINKED run that finds the
 * version changed mid-flight is reported as skipped rather than assumed safe.</p>
 */
public record TableMaintenanceRun(
        UUID runId,
        UUID tableId,
        MaintenanceOperation operation,
        String mode,
        MaintenanceRunState state,
        String versionBefore,
        String versionAfter,
        Map<String, String> details,
        String actor,
        Instant startedAt,
        Instant finishedAt) {

    public TableMaintenanceRun {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(tableId, "tableId");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(state, "state");
        mode = mode == null || mode.isBlank() ? "MANUAL" : mode;
        versionBefore = versionBefore == null ? "" : versionBefore;
        versionAfter = versionAfter == null ? "" : versionAfter;
        details = details == null ? Map.of() : Map.copyOf(details);
        actor = actor == null ? "" : actor;
        startedAt = Objects.requireNonNull(startedAt, "startedAt").truncatedTo(ChronoUnit.MICROS);
        if (finishedAt != null) {
            finishedAt = finishedAt.truncatedTo(ChronoUnit.MICROS);
        }
        if (state == MaintenanceRunState.RUNNING && (finishedAt != null || !versionAfter.isEmpty())) {
            throw new IllegalArgumentException("a running maintenance run cannot have terminal evidence");
        }
        if (state != MaintenanceRunState.RUNNING && finishedAt == null) {
            throw new IllegalArgumentException("a terminal maintenance run requires finishedAt");
        }
    }

    public static TableMaintenanceRun running(TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore,
            String actor, Instant startedAt) {
        return running(record, operation, mode, versionBefore, actor, startedAt, Map.of());
    }

    public static TableMaintenanceRun running(TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore,
            String actor, Instant startedAt, Map<String, String> details) {
        return running(UUID.randomUUID(), record, operation, mode, versionBefore, actor, startedAt, details);
    }

    /** Creates a receipt for a host-reserved run identifier before any physical dispatch. */
    public static TableMaintenanceRun running(UUID runId, TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore,
            String actor, Instant startedAt, Map<String, String> details) {
        return new TableMaintenanceRun(runId, record.tableId(), operation, mode,
                MaintenanceRunState.RUNNING, versionBefore, "", details, actor, startedAt, null);
    }

    /** Distinguishes distributed work requiring explicit continuation from synchronous maintenance. */
    public boolean isWorkerCompaction() {
        return operation.isCompaction() && "WORKER".equals(details.get("compaction_execution"));
    }

    /** Proposes a terminal receipt without replacing any original admission detail. */
    public TableMaintenanceRun finished(MaintenanceRunState finalState, String newVersion,
            Map<String, String> finalDetails, Instant completedAt) {
        if (state != MaintenanceRunState.RUNNING || finalState == MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("Only a RUNNING maintenance run can settle to a terminal state");
        }
        Map<String, String> evidence = new LinkedHashMap<>(details);
        if (finalDetails != null) {
            finalDetails.forEach((key, value) -> {
                String prior = evidence.putIfAbsent(key, value);
                if (prior != null && !prior.equals(value)) {
                    throw new IllegalArgumentException("Cannot replace maintenance admission evidence: " + key);
                }
            });
        }
        return new TableMaintenanceRun(runId, tableId, operation, mode, finalState,
                versionBefore, newVersion, evidence, actor, startedAt, completedAt);
    }
}
