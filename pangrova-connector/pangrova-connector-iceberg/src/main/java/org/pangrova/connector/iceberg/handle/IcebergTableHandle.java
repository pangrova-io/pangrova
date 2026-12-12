package org.pangrova.connector.iceberg.handle;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;

import java.util.Map;
import java.util.Optional;

import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.DeclaredPartitionField;
import org.pangrova.connector.api.metadata.table.SnapshotRange;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Immutable handle referencing an Iceberg table by schema, name, and metadata snapshot.
 *
 * <p>This handle contains only immutable metadata fields (String, long, Optional, Map.of()).
 * The live Iceberg SDK Table object is NOT stored here to prevent SDK object leakage
 * across module boundaries. Consumers needing the SDK Table must reload it via catalog API.</p>
 *
 * <p>Metadata snapshot fields:</p>
 * <ul>
 *   <li>{@code tableLocation} - Base location URI of the table</li>
 *   <li>{@code snapshotId} - Optional snapshot ID for time-travel queries</li>
 *   <li>{@code schemaJson} - JSON serialization of the Iceberg schema</li>
 *   <li>{@code partitionSpecJson} - JSON serialization of the partition spec</li>
 *   <li>{@code formatVersion} - Iceberg table format version (1 or 2)</li>
 *   <li>{@code metadataFileLocation} - Metadata file of the exact metadata this handle captured</li>
 * </ul>
 *
 * <p>Read mode fields (for incremental / time-travel queries):</p>
 * <ul>
 *   <li>{@code readMode} - "FULL" (default), "INCREMENTAL", or "TIME_TRAVEL"</li>
 *   <li>{@code fromSnapshotId} - Start snapshot (exclusive) for incremental reads</li>
 *   <li>{@code toSnapshotId} - End snapshot (inclusive) for incremental reads</li>
 * </ul>
 */
public record IcebergTableHandle(
        String schemaName,
        String tableName,
        String tableLocation,
        Optional<Long> snapshotId,
        String schemaJson,
        String partitionSpecJson,
        int formatVersion,
        Map<String, String> properties,
        String readMode,
        long fromSnapshotId,
        long toSnapshotId,
        long pushedLimit,
        String metadataFileLocation,
        String formatMetadataJson) implements ConnectorTableHandle {

    /** No limit pushed down. */
    public static final long NO_LIMIT = 0L;

    /**
     * Format capabilities this adapter can prove. Equality-delete reads stay
     * disabled until the read path applies them and cross-engine comparison passes.
     */
    public static final org.pangrova.connector.api.metadata.table.TableCapabilities CAPABILITIES =
            new org.pangrova.connector.api.metadata.table.TableCapabilities(
                    true, true, false, true, true, true,
                    java.util.Set.of("partitions", "entries", "files", "manifests",
                            "snapshots", "history", "refs"),
                    java.util.Set.of("COMPACT", "OPTIMIZE", "VACUUM", "EXPIRE_SNAPSHOTS",
                            "REWRITE_MANIFESTS", "REMOVE_ORPHAN_FILES"),
                    org.pangrova.connector.api.enums.WriterFenceKind
                            .FORMAT_IDENTITY_AND_BASE_VERSION);

    /** The accepted exact-version cohort currently supports data reads, not general mutations or system tables. */
    public static final org.pangrova.connector.api.metadata.table.TableCapabilities RETAINED_READ_CAPABILITIES =
            new org.pangrova.connector.api.metadata.table.TableCapabilities(
                    false, false, false, true, false, true, java.util.Set.of(), java.util.Set.of(),
                    org.pangrova.connector.api.enums.WriterFenceKind.NONE);

    /** Connector-owned capability marker; never a publication or write authority. */
    public static final String RETAINED_READ_ONLY_PROPERTY = "pangrova.internal.iceberg-retained-read-only";

    /** Connector-owned evidence for an immutable selected read, not a caller's time-travel hint. */
    public static final String SOURCE_IDENTITY_PROPERTY = "pangrova.read.source_identity";

    /** Default read mode: full snapshot scan. */
    public static final String READ_MODE_FULL = "FULL";
    /** Incremental read: only data files added between two snapshots. */
    public static final String READ_MODE_INCREMENTAL = "INCREMENTAL";
    /** Time-travel read: scan at a specific snapshot. */
    public static final String READ_MODE_TIME_TRAVEL = "TIME_TRAVEL";

    /**
     * Compact constructor with defensive copies and null safety.
     */
    public IcebergTableHandle {
        requireText(schemaName, "schemaName");
        requireText(tableName, "tableName");
        requireText(tableLocation, "tableLocation");
        requireText(schemaJson, "schemaJson");
        partitionSpecJson = partitionSpecJson == null ? "{}" : partitionSpecJson;
        snapshotId = snapshotId == null ? Optional.empty() : snapshotId;
        properties = properties == null ? Map.of() : Map.copyOf(properties);
        readMode = readMode == null ? READ_MODE_FULL : readMode;
        metadataFileLocation = metadataFileLocation == null ? "" : metadataFileLocation;
        formatMetadataJson = formatMetadataJson == null ? "" : formatMetadataJson;
    }

    /** Returns the scan range target captured with the table declaration. */
    public long targetScanRangeBytes() {
        return PropertyUtil.propertyAsLong(properties, TableProperties.SPLIT_SIZE, TableProperties.SPLIT_SIZE_DEFAULT);
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities capabilities() {
        return "true".equals(properties.get(RETAINED_READ_ONLY_PROPERTY))
                ? RETAINED_READ_CAPABILITIES : CAPABILITIES;
    }

    @Override
    public java.util.OptionalInt declaredFormatVersion() {
        return java.util.OptionalInt.of(formatVersion);
    }

    @Override
    public Optional<String> declaredMetadataLocation() {
        return metadataFileLocation.isBlank() ? Optional.empty() : Optional.of(metadataFileLocation);
    }

    @Override
    public Optional<String> declaredFormatMetadataJson() {
        return formatMetadataJson.isBlank() ? Optional.empty() : Optional.of(formatMetadataJson);
    }

    @Override
    public java.util.OptionalInt declaredSchemaId() {
        return java.util.OptionalInt.of(SchemaParser.fromJson(schemaJson).schemaId());
    }

    @Override
    public java.util.OptionalInt declaredPartitionSpecId() {
        return partitionSpec()
                .map(spec -> java.util.OptionalInt.of(spec.specId()))
                .orElseGet(java.util.OptionalInt::empty);
    }

    @Override
    public java.util.List<DeclaredPartitionField> declaredPartitionFields() {
        return partitionSpec()
                .map(spec -> spec.fields().stream()
                        .map(field -> new DeclaredPartitionField(field.sourceId(), field.fieldId(),
                                field.name(), field.transform().toString()))
                        .toList())
                .orElseGet(java.util.List::of);
    }

    /** An absent spec is never replaced by an invented unpartitioned spec. */
    private Optional<PartitionSpec> partitionSpec() {
        if (partitionSpecJson.isBlank() || "{}".equals(partitionSpecJson.trim())) {
            return Optional.empty();
        }
        return Optional.of(PartitionSpecParser.fromJson(SchemaParser.fromJson(schemaJson), partitionSpecJson));
    }

    /** Retains the read-only capability across immutable snapshot and limit selectors. */
    public IcebergTableHandle asRetainedReadOnly() {
        var retained = new java.util.LinkedHashMap<>(properties);
        retained.put(RETAINED_READ_ONLY_PROPERTY, "true");
        return new IcebergTableHandle(schemaName, tableName, tableLocation, snapshotId, schemaJson,
                partitionSpecJson, formatVersion, retained, readMode, fromSnapshotId, toSnapshotId, pushedLimit,
                metadataFileLocation, formatMetadataJson);
    }

    /**
     * Creates a handle with a specific snapshot ID for time-travel queries.
     *
     * @param targetSnapshotId the snapshot ID to query
     * @return a new handle with TIME_TRAVEL read mode
     */
    public IcebergTableHandle withSnapshotId(long targetSnapshotId) {
        return new IcebergTableHandle(
                schemaName, tableName, tableLocation,
                Optional.of(targetSnapshotId), schemaJson, partitionSpecJson,
                formatVersion, selectorProperties(),
                READ_MODE_TIME_TRAVEL, 0L, 0L, pushedLimit, metadataFileLocation, formatMetadataJson);
    }

    /**
     * Creates a handle without a specific snapshot (uses current snapshot).
     *
     * @return a new handle without snapshot ID
     */
    public IcebergTableHandle withoutSnapshotId() {
        return new IcebergTableHandle(
                schemaName, tableName, tableLocation,
                Optional.empty(), schemaJson, partitionSpecJson,
                formatVersion, selectorProperties(),
                READ_MODE_FULL, 0L, 0L, pushedLimit, metadataFileLocation, formatMetadataJson);
    }

    /**
     * Creates a handle for incremental reads between two snapshots.
     *
     * @param startSnapshotId start snapshot (exclusive)
     * @param endSnapshotId   end snapshot (inclusive)
     * @return a new handle with INCREMENTAL read mode
     */
    public IcebergTableHandle withIncrementalRead(long startSnapshotId, long endSnapshotId) {
        return new IcebergTableHandle(
                schemaName, tableName, tableLocation,
                Optional.of(endSnapshotId), schemaJson, partitionSpecJson,
                formatVersion, selectorProperties(),
                READ_MODE_INCREMENTAL, startSnapshotId, endSnapshotId, pushedLimit,
                metadataFileLocation, formatMetadataJson);
    }

    private Map<String, String> selectorProperties() {
        var selected = new java.util.LinkedHashMap<>(properties);
        selected.remove(SOURCE_IDENTITY_PROPERTY);
        return selected;
    }

    /**
     * Creates a handle with a pushed-down row limit.
     *
     * @param limit the maximum number of rows to return
     * @return a new handle with the limit encoded
     */
    public IcebergTableHandle withLimit(long limit) {
        return new IcebergTableHandle(
                schemaName, tableName, tableLocation,
                snapshotId, schemaJson, partitionSpecJson,
                formatVersion, properties,
                readMode, fromSnapshotId, toSnapshotId, limit, metadataFileLocation, formatMetadataJson);
    }

    /**
     * Returns true if a limit has been pushed down into this handle.
     */
    public boolean hasLimit() {
        return pushedLimit > NO_LIMIT;
    }

    @Override
    public ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
        return withSnapshotId(snapshotId(snapshotToken));
    }

    private static long snapshotId(String snapshotToken) {
        try {
            long id = Long.parseLong(snapshotToken);
            if (id <= 0 || !Long.toString(id).equals(snapshotToken)) {
                throw new NumberFormatException("non-canonical Iceberg snapshot");
            }
            return id;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Invalid Iceberg snapshot token", invalid);
        }
    }

    @Override
    public ConnectorTableHandle withIncrementalRange(SnapshotRange range) {
        if (range == null) {
            throw new IllegalArgumentException("range must not be null");
        }
        return withIncrementalRead(range.fromInclusive(), range.toInclusive());
    }

    @Override
    public Optional<SnapshotRange> incrementalRange() {
        return READ_MODE_INCREMENTAL.equals(readMode)
                ? Optional.of(new SnapshotRange(fromSnapshotId, toSnapshotId))
                : Optional.empty();
    }
}
