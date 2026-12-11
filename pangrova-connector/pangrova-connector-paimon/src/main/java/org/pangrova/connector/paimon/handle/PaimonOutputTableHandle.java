package org.pangrova.connector.paimon.handle;

import org.apache.paimon.schema.TableSchema;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativePhysicalWriteAllocation;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonAppendSelection;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Immutable handle for Paimon table write operations.
 *
 * <p>This handle contains only immutable metadata fields. The live Paimon SDK Table
 * object is NOT stored here to prevent SDK object leakage across module boundaries.
 * Consumers needing the SDK Table must reload it via catalog API.</p>
 *
 * <p>Metadata snapshot fields:</p>
 * <ul>
 *   <li>{@code tableLocation} - Base location URI of the table</li>
 *   <li>{@code tableUuid} - SDK table identity used to fence drop/recreate</li>
 *   <li>{@code schemaFingerprint} - Canonical schema identity captured at planning</li>
 *   <li>{@code rowTypeJson} - JSON serialization of the Paimon RowType schema</li>
 *   <li>{@code primaryKeys} - List of primary key column names</li>
 *   <li>{@code partitionKeys} - List of partition key column names</li>
 * </ul>
 */
public record PaimonOutputTableHandle(
        String schemaName,
        String tableName,
        String tableLocation,
        String tableUuid,
        String schemaFingerprint,
        String rowTypeJson,
        Layout layout,
        WriteSemantics write) implements ConnectorOutputTableHandle {

    /**
     * Compact constructor with defensive copies and null safety.
     */
    public PaimonOutputTableHandle {
        requireText(schemaName, "schemaName");
        requireText(tableName, "tableName");
        requireText(tableLocation, "tableLocation");
        requireText(tableUuid, "tableUuid");
        requireText(schemaFingerprint, "schemaFingerprint");
        requireText(rowTypeJson, "rowTypeJson");
        java.util.Objects.requireNonNull(layout, "layout");
        java.util.Objects.requireNonNull(write, "write");
        if (write.authoritativeAppend().isPresent()) {
            requireAuthoritativeAppend(schemaName, tableName, tableLocation, tableUuid, schemaFingerprint,
                    layout, write);
        }
        if (write.physicalAllocation().isPresent()) {
            var allocation = write.physicalAllocation().orElseThrow();
            if (allocation.baseSnapshotId() != write.baseSnapshotId()
                    || !allocation.policy().writeMode().equals(write.mode())) {
                throw new IllegalArgumentException("Physical allocation differs from the output write authority");
            }
        }
    }

    private static void requireAuthoritativeAppend(String schemaName, String tableName, String tableLocation,
            String tableUuid, String schemaFingerprint, Layout layout, WriteSemantics write) {
        var selected = write.authoritativeAppend().orElseThrow();
        if (write.physicalAllocation().isPresent() || !List.of("INSERT", "DELETE", "MERGE").contains(write.mode())
                || (!"INSERT".equals(write.mode()) && (layout.primaryKeys().isEmpty() || selected.snapshot() <= 0))
                || !write.overwritePartition().isEmpty()
                || write.baseSnapshotId() != selected.workerBaseSnapshot()) {
            throw new IllegalArgumentException("Authoritative Paimon append requires the exclusive ordinary layout");
        }
        var schema = TableSchema.fromJson(selected.seed().json());
        if (!schema.primaryKeys().equals(layout.primaryKeys())
                || !schema.partitionKeys().equals(layout.partitionKeys())) {
            throw new IllegalArgumentException("Authoritative Paimon output layout differs from its exact SDK seed");
        }
        var root = selected.root();
        if (!schemaName.equals(root.schema()) || !tableName.equals(root.table())
                || !tableUuid.equals(root.tableUuid().toString()) || !tableLocation.equals(root.scope().tableRoot())
                || !schemaFingerprint.equals(root.schemaFingerprint())) {
            throw new IllegalArgumentException("Authoritative append selection differs from its exact output handle");
        }
    }

    public record Layout(List<String> primaryKeys, List<String> partitionKeys) {
        public Layout {
            primaryKeys = List.copyOf(primaryKeys);
            partitionKeys = List.copyOf(partitionKeys);
        }
    }

    /** Exclusive prefixes for files staged by this SDK allocation across all dispatched attempts. */
    public record StagedFileNames(UUID allocationId, String dataPrefix, String changelogPrefix) {
        public StagedFileNames {
            java.util.Objects.requireNonNull(allocationId, "allocationId");
            requireAllocatedPrefix(dataPrefix, allocationId);
            requireAllocatedPrefix(changelogPrefix, allocationId);
        }

        private static void requireAllocatedPrefix(String prefix, UUID allocation) {
            requireText(prefix, "staged file prefix");
            if (!prefix.endsWith("pg-" + allocation + "-") || prefix.indexOf('/') >= 0
                    || prefix.indexOf('\\') >= 0 || prefix.indexOf(':') >= 0 || prefix.indexOf('?') >= 0
                    || prefix.indexOf('#') >= 0 || prefix.chars().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Invalid Paimon staged file prefix");
            }
        }
    }

    public record WriteSemantics(Map<String, String> overwritePartition, String mode, long baseSnapshotId,
                                 StagedFileNames stagedFileNames,
                                 Optional<NativePhysicalWriteAllocation> physicalAllocation,
                                 Optional<PaimonAppendSelection> authoritativeAppend) {
        public WriteSemantics {
            overwritePartition = Map.copyOf(overwritePartition);
            java.util.Objects.requireNonNull(stagedFileNames, "stagedFileNames");
            physicalAllocation = java.util.Objects.requireNonNull(physicalAllocation, "physicalAllocation");
            authoritativeAppend = java.util.Objects.requireNonNull(authoritativeAppend, "authoritativeAppend");
            if (!List.of("INSERT", "OVERWRITE", "DELETE", "MERGE").contains(mode)
                    || baseSnapshotId < -1) {
                throw new IllegalArgumentException("Invalid Paimon write mode or source snapshot");
            }
        }
    }

    public List<String> primaryKeys() { return layout.primaryKeys(); }
    public List<String> partitionKeys() { return layout.partitionKeys(); }
    public Map<String, String> overwritePartition() { return write.overwritePartition(); }
    public String mode() { return write.mode(); }
    public long baseSnapshotId() { return write.baseSnapshotId(); }
    public StagedFileNames stagedFileNames() { return write.stagedFileNames(); }
    public Optional<PaimonAppendSelection> authoritativeAppend() { return write.authoritativeAppend(); }

    @Override
    public Optional<SchemaTableName> targetTable() {
        return Optional.of(new SchemaTableName(schemaName, tableName));
    }

    @Override
    public boolean requiresOriginalSdkPublication() {
        return authoritativeAppend().isPresent();
    }

    @Override
    public String writeMode() {
        return overwritePartition().isEmpty() ? mode() : "OVERWRITE_PARTITIONED";
    }

    /**
     * Paimon allocates row sequences inside a writer. Independent writers prepared from
     * the same snapshot cannot order repeated changes to one key across poll boundaries.
     */
    @Override
    public boolean requiresSingleCdcRange() {
        return "MERGE".equals(mode()) && authoritativeAppend().isEmpty();
    }

    @Override
    public OptionalLong writeBaseSnapshotId() {
        return baseSnapshotId() < 0 ? OptionalLong.empty() : OptionalLong.of(baseSnapshotId());
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.table.TableIdentity> tableIdentity() {
        return Optional.of(new org.pangrova.connector.api.metadata.table.TableIdentity(
                "PAIMON", tableUuid, tableLocation, schemaFingerprint));
    }

    @Override
    public Optional<NativePhysicalWriteAllocation> nativePhysicalWriteAllocation() {
        return write.physicalAllocation();
    }

    /**
     * Binds the single immutable physical allocation to this output handle.
     *
     * @param allocation the exact SDK output allocation
     * @return an allocated output handle
     */
    public PaimonOutputTableHandle withPhysicalAllocation(NativePhysicalWriteAllocation allocation) {
        if (write.physicalAllocation().isPresent() || authoritativeAppend().isPresent()) {
            throw new IllegalStateException("Output already has an exclusive write authority");
        }
        return new PaimonOutputTableHandle(schemaName, tableName, tableLocation, tableUuid,
                schemaFingerprint, rowTypeJson, layout,
                new WriteSemantics(overwritePartition(), mode(), baseSnapshotId(),
                        stagedFileNames(), Optional.of(allocation), Optional.empty()));
    }

    /** Rebinds the handle to the base snapshot confirmed by the commit recovery path. */
    public PaimonOutputTableHandle withBaseSnapshotId(long originalBaseSnapshotId) {
        if (authoritativeAppend().isPresent() && originalBaseSnapshotId != baseSnapshotId()) {
            throw new IllegalStateException("Authoritative Paimon output cannot change its exact parent");
        }
        return new PaimonOutputTableHandle(schemaName, tableName, tableLocation, tableUuid,
                schemaFingerprint, rowTypeJson, layout,
                new WriteSemantics(overwritePartition(), mode(),
                        originalBaseSnapshotId, stagedFileNames(), write.physicalAllocation(),
                        authoritativeAppend()));
    }

    /**
     * Returns true if this table has primary keys (LSM merge-on-read table).
     */
    public boolean hasPrimaryKeys() {
        return !primaryKeys().isEmpty();
    }

    /**
     * Returns true if this table is partitioned.
     */
    public boolean isPartitioned() {
        return !partitionKeys().isEmpty();
    }
}
