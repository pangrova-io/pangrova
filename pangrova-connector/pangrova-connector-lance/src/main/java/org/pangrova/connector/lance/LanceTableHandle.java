package org.pangrova.connector.lance;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import java.util.List;
import java.util.Map;

/** Exact immutable catalog view used by all splits in one SQL query. */
public record LanceTableHandle(String catalog, String tenantId, SchemaTableName table,
        String tableId, String datasetUri, List<LanceColumn> columns, Map<String, String> properties,
        byte[] schemaFence, long version, long revision, long rowCount) implements ConnectorTableHandle {

    /** Format capabilities this adapter can prove, including stable-row-ID deletion. */
    public static final org.pangrova.connector.api.metadata.table.TableCapabilities CAPABILITIES =
            new org.pangrova.connector.api.metadata.table.TableCapabilities(
                    true, true, false, true, true, false,
                    java.util.Set.of(), java.util.Set.of(),
                    org.pangrova.connector.api.enums.WriterFenceKind
                            .FORMAT_IDENTITY_AND_BASE_VERSION);

    public LanceTableHandle {
        columns = List.copyOf(columns);
        properties = Map.copyOf(properties);
        schemaFence = schemaFence.clone();
        if (columns.isEmpty() || schemaFence.length != 32 || version < 0 || revision <= 0 || rowCount < 0) {
            throw new IllegalArgumentException("Invalid durable Lance table state");
        }
        requireText(catalog);
        requireText(tenantId);
        requireText(tableId);
        requireText(datasetUri);
        java.util.Objects.requireNonNull(table, "table");
        requireText(table.schema());
        requireText(table.table());
        LanceFileDeclaration.requireExact(columns, properties);
    }

    @Override public boolean supportsBlobWindow(String column, long stableRowId) {
        return version > 0 && (datasetUri.startsWith("s3://") || datasetUri.startsWith("oss://"))
                && stableRowId >= 0 && stableRowId < rowCount
                && LanceManagedBlobDeclaration.declared(properties)
                && LanceManagedBlobDeclaration.qualifiedWriteColumns(properties, columns).contains(column);
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits>
            sqlOriginalInputLimits() {
        if (!datasetUri.startsWith("s3://") || !LanceManagedBlobDeclaration.declared(properties)) {
            return java.util.Optional.empty();
        }
        LanceManagedBlobDeclaration.qualifiedWriteColumns(properties, columns);
        return java.util.Optional.of(LanceManagedBlobDeclaration.sqlLimits(rowCount));
    }

    @Override public boolean requiresStableRowIdentity() {
        return ordinaryIdentityAt(version);
    }

    private boolean ordinaryIdentityAt(long acceptedVersion) {
        return acceptedVersion > 0 && StorageObjectScope.remoteProvider(datasetUri).isPresent()
                && !LanceManagedBlobDeclaration.declared(properties)
                && !LanceRealtimeTableDeclaration.declared(properties);
    }

    // Stable row take and search index publication have a narrower scope than identity protection.
    boolean publishedOrdinaryS3() {
        return datasetUri.startsWith("s3://") && requiresStableRowIdentity();
    }

    @Override public boolean supportsStableRowUpdate() { return stableIdentityProjection(); }
    @Override public boolean supportsStableRowTake() { return stableTakeAt(version); }

    /** Only the immutable declaration shape and an independently selected positive native version are needed. */
    boolean stableTakeAt(long acceptedVersion) {
        return datasetUri.startsWith("s3://") && ordinaryIdentityAt(acceptedVersion) && standardStableShape();
    }

    private boolean stableIdentityProjection() {
        // Shape eligibility is separate from the operation-specific role checked at allocation.
        return requiresStableRowIdentity() && standardStableShape();
    }

    private boolean standardStableShape() {
        return LanceOutputHandle.schemaProfile(datasetUri, properties, columns)
                        == org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD
                && columns.stream().noneMatch(column ->
                        ConnectorTableHandle.STABLE_ROW_ID.equalsIgnoreCase(column.name()));
    }

    @Override public DeleteMutationMode plannedDeleteMode() {
        return publishedOrdinaryS3() || (datasetUri.startsWith("oss://") && stableIdentityProjection())
                ? DeleteMutationMode.STABLE_ROWS : DeleteMutationMode.COPY_ON_WRITE;
    }

    @Override public List<LanceColumn> columns() { return List.copyOf(columns); }
    @Override public Map<String, String> properties() { return Map.copyOf(properties); }
    @Override public byte[] schemaFence() { return schemaFence.clone(); }

    /**
     * Value equality over the whole durable state, including the schema fence bytes.
     *
     * <p>The generated record equality compares the fence array by reference, and the defensive copies
     * above guarantee that no two handles ever share an array instance, so two views of one table would
     * never compare equal.</p>
     */
    @Override public boolean equals(Object other) {
        return this == other || (other instanceof LanceTableHandle that
                && catalog.equals(that.catalog)
                && tenantId.equals(that.tenantId)
                && table.equals(that.table)
                && tableId.equals(that.tableId)
                && datasetUri.equals(that.datasetUri)
                && columns.equals(that.columns)
                && properties.equals(that.properties)
                && java.util.Arrays.equals(schemaFence, that.schemaFence)
                && version == that.version
                && revision == that.revision
                && rowCount == that.rowCount);
    }

    @Override public int hashCode() {
        return java.util.Objects.hash(catalog, tenantId, table, tableId, datasetUri, columns, properties,
                java.util.Arrays.hashCode(schemaFence), version, revision, rowCount);
    }

    /** Selects an exact version; metadata and split access resolve its persisted publication evidence. */
    @Override public ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
        long snapshotId;
        try {
            snapshotId = Long.parseLong(snapshotToken);
            if (snapshotId <= 0 || !Long.toString(snapshotId).equals(snapshotToken)) {
                throw new NumberFormatException("non-canonical Lance snapshot");
            }
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Lance snapshot must be a positive canonical token", invalid);
        }
        return new LanceTableHandle(catalog, tenantId, table, tableId, datasetUri, columns, properties,
                schemaFence, snapshotId, revision, rowCount);
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Lance table identity must not be blank");
        }
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities capabilities() {
        return CAPABILITIES;
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.table.TableIdentity> tableIdentity() {
        return java.util.Optional.of(new org.pangrova.connector.api.metadata.table.TableIdentity(
                "LANCE", tableId, datasetUri, hex(schemaFence)));
    }

    static String hex(byte[] bytes) {
        return java.util.HexFormat.of().formatHex(bytes);
    }
}
