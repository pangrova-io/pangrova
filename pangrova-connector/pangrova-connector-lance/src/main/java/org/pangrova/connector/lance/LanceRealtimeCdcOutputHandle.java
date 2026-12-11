package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Original event-table output handle; never represents a conventional Native Dataset append. */
public record LanceRealtimeCdcOutputHandle(LanceTableHandle table, RealtimeCdcEventAllocation eventAllocation,
        String mode) implements RealtimeCdcOutputHandle {
    public LanceRealtimeCdcOutputHandle {
        Objects.requireNonNull(table, "original event table");
        Objects.requireNonNull(eventAllocation, "original event allocation");
        var base = eventAllocation.acceptedBase();
        if (!MODE.equals(mode) || table.version() < 2 || !LanceRealtimeTableDeclaration.declared(table.properties())
                || !exactColumns(table)
                || !base.deployment().catalog().equals(table.catalog()) || !base.tenant().equals(table.tenantId())
                || !base.tableId().equals(table.tableId()) || base.generation() != 1
                || !base.datasetUri().equals(table.datasetUri()) || base.version() != table.version()
                || !Arrays.equals(base.schemaSha256(), table.schemaFence())) {
            throw new IllegalArgumentException("Realtime event handle differs from its exact accepted table");
        }
    }

    static boolean exactColumns(LanceTableHandle table) {
        return LanceRealtimeTableDeclaration.exactColumns(table.columns());
    }

    @Override public Optional<SchemaTableName> targetTable() { return Optional.of(table.table()); }
    @Override public OptionalLong writeBaseSnapshotId() { return OptionalLong.of(table.version()); }
    @Override public Optional<TableIdentity> tableIdentity() { return table.tableIdentity(); }
}
