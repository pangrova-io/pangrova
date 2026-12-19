package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionRunIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable admission details for the distributed Worker path. The existing maintenance
 * history stores them before dispatch; a continuation reopens the original receipt, not
 * current configuration, a fresh snapshot, or a new execution anchor.
 */
@Internal
public record WorkerCompactionRunAdmission(CompactionPlan.Budget budget, Instant deadline,
        String catalogSha256, String tableSha256, String securitySha256,
        String ownerId, String ownerIncarnation, long executionFence) {

    static final String MODE = "compaction_execution";
    static final String WORKER = "WORKER";
    private static final String PREFIX = "compaction_";

    public WorkerCompactionRunAdmission {
        Objects.requireNonNull(budget, "admitted budget");
        Objects.requireNonNull(deadline, "admitted deadline");
        Sha256Digests.requireSha256(catalogSha256, "admitted catalog");
        Sha256Digests.requireSha256(tableSha256, "admitted table");
        Sha256Digests.requireSha256(securitySha256, "admitted policy context");
        if (ownerId == null || ownerId.isBlank() || ownerIncarnation == null || ownerIncarnation.isBlank()
                || executionFence <= 0 || budget.maxInputBytesPerGroup() == Long.MAX_VALUE
                || budget.maxWorkingSetBytesPerGroup() == Long.MAX_VALUE
                || budget.maxOutputBytesPerGroup() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Worker compaction requires bounded original execution admission");
        }
    }

    /** Captures the original finite budgets, catalog identity and backend-issued execution fence. */
    public static WorkerCompactionRunAdmission capture(CompactionPlan.Budget budget, Instant deadline,
            CatalogExecutionBinding catalog, TableIdentity table, String schema, String name,
            ExecutionAnchor anchor, SecurityContext security) {
        return new WorkerCompactionRunAdmission(budget, Instant.ofEpochMilli(deadline.toEpochMilli()),
                sha256(catalog.toByteArray()), CompactionRunIdentity.tableSha256(table, schema, name),
                sha256(security.toByteArray()), anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken());
    }

    /** Complete immutable details to be stored with the original maintenance run. */
    public Map<String, String> details(String tenant, LeaseEntry lease) {
        Map<String, String> result = new LinkedHashMap<>(
                ConnectorMaintenanceRun.admission(tenant, lease.holderId(), lease.epoch()));
        result.put(MODE, WORKER);
        result.put(PREFIX + "deadline_ms", Long.toString(deadline.toEpochMilli()));
        result.put(PREFIX + "catalog_sha256", catalogSha256);
        result.put(PREFIX + "table_sha256", tableSha256);
        result.put(PREFIX + "security_sha256", securitySha256);
        result.put(PREFIX + "owner_id", ownerId);
        result.put(PREFIX + "owner_incarnation", ownerIncarnation);
        result.put(PREFIX + "execution_fence", Long.toString(executionFence));
        result.put(PREFIX + "groups", Integer.toString(budget.maxGroupsPerPage()));
        result.put(PREFIX + "references", Integer.toString(budget.maxReferenceBytesPerPage()));
        result.put(PREFIX + "input_files", Integer.toString(budget.maxInputFilesPerGroup()));
        result.put(PREFIX + "input_bytes", Long.toString(budget.maxInputBytesPerGroup()));
        result.put(PREFIX + "working_bytes", Long.toString(budget.maxWorkingSetBytesPerGroup()));
        result.put(PREFIX + "output_files", Integer.toString(budget.maxOutputFilesPerGroup()));
        result.put(PREFIX + "output_bytes", Long.toString(budget.maxOutputBytesPerGroup()));
        return Map.copyOf(result);
    }

    /** Restores the finite original admission; absence is never interpreted as a local default. */
    public static WorkerCompactionRunAdmission reopen(TableMaintenanceRun run) {
        var d = run.details();
        if (!run.operation().isCompaction() || !WORKER.equals(d.get(MODE))) {
            throw new IllegalArgumentException("Maintenance receipt is not an admitted Worker compaction");
        }
        return new WorkerCompactionRunAdmission(new CompactionPlan.Budget(
                integer(d, "groups"), integer(d, "references"), integer(d, "input_files"),
                number(d, "input_bytes"), number(d, "working_bytes"), integer(d, "output_files"),
                number(d, "output_bytes")), Instant.ofEpochMilli(number(d, "deadline_ms")),
                required(d, "catalog_sha256"), required(d, "table_sha256"), required(d, "security_sha256"),
                required(d, "owner_id"),
                required(d, "owner_incarnation"), number(d, "execution_fence"));
    }

    /** Reconstitutes the connector's original admitted run using live verified ownership. */
    public ConnectorMaintenanceRun requireOriginal(TableMaintenanceRun run, LeaseEntry lease,
            CatalogExecutionBinding catalog, ExecutionAnchor anchor, SecurityContext security) {
        if (run.state() != MaintenanceRunState.RUNNING
                || !run.runId().toString().equals(anchor.executionId())
                || !("table-maintenance:" + run.tableId()).equals(lease.leaseKey())
                || !run.actor().equals(security.getPrincipal())
                || !details(security.getTenantId(), lease).equals(run.details())
                || !catalogSha256.equals(sha256(catalog.toByteArray()))
                || !securitySha256.equals(sha256(security.toByteArray()))
                || !ownerId.equals(anchor.ownerId()) || !ownerIncarnation.equals(anchor.ownerIncarnation())
                || executionFence != anchor.fencingToken()) {
            throw new IllegalStateException("Original Worker compaction ownership or admission differs");
        }
        return new ConnectorMaintenanceRun(run.tableId(), run.runId(),
                lease.holderId(), lease.epoch(), run.versionBefore());
    }

    /** A fresh authenticated call may request finalization, without inheriting original Worker authority. */
    CompactionPlanningRequest requireSuccessor(TableMaintenanceRun run, WorkerCompactionRunHost.Target target,
            CompactionPlan.Budget currentBudget, ExecutionAnchor claim) {
        var original = new ConnectorMaintenanceRun(run.tableId(), run.runId(), run.details().get("lease_holder"),
                Long.parseLong(run.details().get("lease_epoch")), run.versionBefore());
        var key = new SourceTableKey(target.security().getTenantId(),
                new SchemaTableName(target.table().schema(), target.table().table()));
        var request = new CompactionPlanningRequest(original, key, target.physical(), budget, target.catalog(),
                target.security(), deadline.toEpochMilli());
        if (run.state() != MaintenanceRunState.RUNNING || !run.runId().toString().equals(claim.executionId())
                || claim.fencingToken() <= executionFence || !run.tableId().equals(target.table().tableId())
                || run.operation() != target.operation() || !run.mode().equals(target.mode())
                || !run.versionBefore().equals(target.version()) || !budget.equals(currentBudget)
                || !run.actor().equals(request.principal())
                || !request.tenant().equals(run.details().get("maintenance_tenant"))
                || !catalogSha256.equals(request.catalogSha256()) || !tableSha256.equals(request.tableSha256())
                || !securitySha256.equals(request.securitySha256())) {
            throw new IllegalStateException("Successor does not match the original Worker compaction admission");
        }
        return request;
    }

    /** Requires the exact logical and physical table admitted by the durable receipt. */
    void requireTable(TableIdentity table, String schema, String name) {
        if (!tableSha256.equals(CompactionRunIdentity.tableSha256(table, schema, name))) {
            throw new IllegalStateException("Compaction table differs from its admitted identity");
        }
    }

    private static String sha256(byte[] bytes) { return Sha256Digests.sha256Hex(bytes); }

    private static int integer(Map<String, String> details, String key) {
        return Math.toIntExact(number(details, key));
    }

    private static long number(Map<String, String> details, String key) {
        return Long.parseLong(required(details, key));
    }

    private static String required(Map<String, String> details, String key) {
        return Objects.requireNonNull(details.get(PREFIX + key), "Missing compaction admission " + key);
    }
}
