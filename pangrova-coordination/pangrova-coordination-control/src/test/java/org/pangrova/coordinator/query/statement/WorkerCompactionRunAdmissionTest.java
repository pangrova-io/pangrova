package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.table.memory.maintenance.InMemoryTableControlMaintenanceStore;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerCompactionRunAdmissionTest {
    private static final Instant NOW = Instant.parse("2026-12-07T01:00:00Z");

    @Test
    void reopensFiniteOriginalRunAfterAnotherSkippedHistoryEntry() {
        var tableId = UUID.randomUUID();
        var runId = UUID.randomUUID();
        var table = TableControlRecord.builder().tableId(tableId).name("cat", "db", "table")
                .format("fixture").ownershipMode(OwnershipMode.MANAGED)
                .state(TableControlState.ACTIVE).provenance(TableControlProvenance.CREATED)
                .metadataRevision(1).createdAt(NOW).updatedAt(NOW).build();
        var physical = new TableIdentity("fixture", "uuid", "location", "schema");
        var lease = new LeaseEntry("table-maintenance:" + tableId, "attempt", 3, NOW, NOW.plusSeconds(60));
        var anchor = new ExecutionAnchor(runId.toString(), "coord", "process", 2, NOW, NOW.plusSeconds(60));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("cat")
                .setConnectorProvider("fixture").setCatalogIncarnationId("incarnation").setCatalogRevision(1).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("actor").build();
        var budget = new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
        var admission = WorkerCompactionRunAdmission.capture(budget, NOW.plusSeconds(40), catalog, physical,
                "db", "table", anchor, security);
        var storage = new InMemoryTableControlMaintenanceStore();
        var originalHistory = new TableControlMaintenanceService(storage, Clock.fixed(NOW, ZoneOffset.UTC));
        var original = originalHistory.admitRun(runId, table, MaintenanceOperation.COMPACT, "MANUAL", "version1",
                security.getPrincipal(), admission.details(security.getTenantId(), lease));

        var resumedHistory = new TableControlMaintenanceService(
                storage, Clock.fixed(NOW.plusSeconds(2), ZoneOffset.UTC));
        var skipped = resumedHistory.beginRun(table, MaintenanceOperation.OPTIMIZE, "MANUAL", "", "other");
        resumedHistory.finishRun(skipped, MaintenanceRunState.SKIPPED, "", Map.of("reason", "lease busy"));

        assertThat(resumedHistory.findPendingWorkerCompaction(tableId)).contains(original);
        var reopened = resumedHistory.requireRun(runId);
        assertThat(reopened).isEqualTo(original);
        var restored = WorkerCompactionRunAdmission.reopen(reopened);
        assertThat(restored).isEqualTo(admission);
        restored.requireTable(physical, "db", "table");
        var connectorRun = restored.requireOriginal(reopened, lease, catalog, anchor, security);
        assertThat(connectorRun.runId()).isEqualTo(runId);
        assertThat(connectorRun.versionBefore()).isEqualTo("version1");
        assertThat(restored.budget()).isEqualTo(budget);
        resumedHistory.finishRun(reopened, MaintenanceRunState.SUCCEEDED, "version2", Map.of("rows", "1"));
        assertThat(resumedHistory.findPendingWorkerCompaction(tableId)).isEmpty();
    }
}
