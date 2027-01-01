package org.pangrova.connector.lance;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import java.util.Optional;
import java.util.OptionalLong;

/** Connector allocation pinned to the table incarnation, tenant, schema and visible version. */
public record LanceOutputHandle(LanceTableHandle table, NativeWriteAllocation allocation, String mode,
        org.pangrova.connector.api.metadata.AcceptedSourceSnapshot acceptedBase,
        @JsonInclude(JsonInclude.Include.NON_NULL) NativeOriginalArrowInputAllocation originalInput,
        @JsonInclude(JsonInclude.Include.NON_NULL) ExactObjectRevision ordinaryBaseManifestRevision,
        @JsonInclude(JsonInclude.Include.NON_NULL) NativeDatasetFileLimits ordinaryLimits,
        @JsonInclude(JsonInclude.Include.NON_NULL) Boolean extentBase)
        implements ConnectorOutputTableHandle {
    public LanceOutputHandle(LanceTableHandle table, NativeWriteAllocation allocation, String mode,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot acceptedBase,
            NativeOriginalArrowInputAllocation originalInput, ExactObjectRevision ordinaryBaseManifestRevision,
            NativeDatasetFileLimits ordinaryLimits) {
        this(table, allocation, mode, acceptedBase, originalInput, ordinaryBaseManifestRevision, ordinaryLimits, null);
    }

    public LanceOutputHandle(LanceTableHandle table, NativeWriteAllocation allocation, String mode,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot acceptedBase) {
        this(table, allocation, mode, acceptedBase, null, null, null);
    }
    public LanceOutputHandle(LanceTableHandle table, NativeWriteAllocation allocation, String mode,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot acceptedBase,
            NativeOriginalArrowInputAllocation originalInput) {
        this(table, allocation, mode, acceptedBase, originalInput, null, null);
    }
    public LanceOutputHandle(LanceTableHandle table, NativeWriteAllocation allocation, String mode,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot acceptedBase,
            NativeOriginalArrowInputAllocation originalInput, ExactObjectRevision ordinaryBaseManifestRevision) {
        this(table, allocation, mode, acceptedBase, originalInput, ordinaryBaseManifestRevision, null);
    }

    public LanceOutputHandle {
        if (extentBase != null && (!extentBase || acceptedBase == null || originalInput == null
                || allocation.operation() != NativeWriteOperation.APPEND || ordinaryBaseManifestRevision != null
                || ordinaryLimits != null || !LanceManagedBlobDeclaration.declared(table.properties())
                || StorageObjectScope.remoteProvider(table.datasetUri()).isEmpty())) {
            throw new IllegalArgumentException("Typed extent base requires an original eager Blob APPEND");
        }
        if (ordinaryLimits != null && (ordinaryLimits.maximumFileBytes() > 64L * 1024 * 1024
                || ordinaryLimits.maximumTransactionBytes() > 1024 * 1024
                || originalInput != null
                    || StorageObjectScope.remoteProvider(table.datasetUri()).isEmpty()
                || !ordinaryMode(table, allocation, mode)
                || LanceManagedBlobDeclaration.declared(table.properties()))) {
            throw new IllegalArgumentException("Invalid explicit ordinary file roster limit");
        }
        if (!table.datasetUri().equals(allocation.datasetUri()) || table.version() != allocation.readVersion()
                || !table.columns().stream().map(LanceColumn::name).toList().equals(allocation.writeColumnNames())
                || !java.util.Arrays.equals(table.schemaFence(), allocation.schemaFenceSha256())) {
            throw new IllegalArgumentException("Lance allocation differs from table snapshot");
        }
        if ((table.version() == 0) != (acceptedBase == null)) {
            throw new IllegalArgumentException("Positive Dataset write requires exact accepted base membership");
        }
        if (acceptedBase != null && (!acceptedBase.tableId().equals(table.tableId())
                || !acceptedBase.tenant().equals(table.tenantId())
                || !acceptedBase.datasetUri().equals(table.datasetUri())
                || acceptedBase.version() != table.version() || acceptedBase.generation() != 1
                || !java.util.Arrays.equals(acceptedBase.schemaSha256(), table.schemaFence()))) {
            throw new IllegalArgumentException("Dataset allocation accepted base differs");
        }
        if (ordinaryBaseManifestRevision != null) {
            if (acceptedBase == null || originalInput != null
                    || StorageObjectScope.remoteProvider(table.datasetUri()).isEmpty()
                    || allocation.operation() == NativeWriteOperation.CREATE
                    || !ordinaryMode(table, allocation, mode)
                    || LanceManagedBlobDeclaration.declared(table.properties())
                    || ordinaryBaseManifestRevision.provider()
                            != StorageObjectScope.requireRemoteProvider(table.datasetUri())
                    || !ordinaryBaseManifestRevision.scopeSha256().equals(acceptedBase.exactRevisionScopeSha256())
                    || ordinaryBaseManifestRevision.sizeBytes() != acceptedBase.manifestSize()
                    || !("/" + ordinaryBaseManifestRevision.objectKey()).equals(java.net.URI.create(
                            table.datasetUri() + "/" + acceptedBase.manifestRelativePath()).getRawPath())) {
                throw new IllegalArgumentException("Ordinary APPEND base receipt differs from its accepted manifest");
            }
        }
        validateMode(allocation, mode);
        if (allocation.operation().updatesStableRows() && (ordinaryLimits == null
                || ordinaryBaseManifestRevision == null || !table.supportsStableRowUpdate())) {
            throw new IllegalArgumentException("Stable row replacement requires an exact ordinary remote parent");
        }
        if (originalInput != null) {
            LanceManagedBlobDeclaration.requireInput(table, allocation, originalInput);
        }
    }
    /** Only a private connector allocation already observed through Native may attach this companion. */
    LanceOutputHandle withOriginalInput(NativeOriginalArrowInputAllocation input) {
        return withOriginalInput(input, acceptedWriteBaseExtent());
    }

    /** Only the same qualified original accepted owner can select the typed allocation marker. */
    LanceOutputHandle withOriginalInput(NativeOriginalArrowInputAllocation input, boolean extent) {
        if (acceptedWriteBaseExtent() && !extent) {
            throw new IllegalArgumentException("Cannot downgrade the original typed APPEND handle");
        }
        return new LanceOutputHandle(table, allocation, mode, acceptedBase,
                java.util.Objects.requireNonNull(input), null, null, extent ? Boolean.TRUE : null);
    }

    @Override public boolean acceptedWriteBaseExtent() {
        return Boolean.TRUE.equals(extentBase);
    }

    @Override public Optional<NativeOriginalArrowInputAllocation> nativeOriginalArrowInputAllocation() {
        return Optional.ofNullable(originalInput);
    }

    @Override public Optional<org.pangrova.connector.api.metadata.SourceTableState> originalBlobGenesisSource() {
        return originalInput != null && table.version() == 0 && table.revision() == 1 && table.rowCount() == 0
                && allocation.operation() == NativeWriteOperation.CREATE && acceptedBase == null
                && LanceManagedBlobDeclaration.declared(table.properties()) ? Optional.of(LanceCatalogStore.state(table))
                : Optional.empty();
    }

    @Override public Optional<org.pangrova.connector.api.metadata.SourceTableState> originalBlobAppendSource() {
        return originalInput!=null && Boolean.TRUE.equals(extentBase) && acceptedBase!=null
                && table.version()>0 && table.version()==acceptedBase.version() && table.rowCount()>0
                && table.tableId().equals(acceptedBase.tableId()) && table.datasetUri().equals(acceptedBase.datasetUri())
                && allocation.operation()==NativeWriteOperation.APPEND && LanceManagedBlobDeclaration.declared(table.properties())
                ? Optional.of(LanceCatalogStore.state(table)):Optional.empty();
    }

    /** Only the original qualified ordinary cohort allocates bounded V2.0 files, never a Blob output. */
    @Override public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
        var provider = StorageObjectScope.remoteProvider(table.datasetUri());
        if (originalInput != null || LanceManagedBlobDeclaration.declared(table.properties())
                || provider.isEmpty()
                || (provider.orElseThrow() == StorageType.S3 && ordinaryLimits == null)
                || !ordinaryMode(table, allocation, mode)
                || (table.version() > 0 && ordinaryBaseManifestRevision == null)) {
            return Optional.empty();
        }
        StorageObjectScope.canonical(provider.orElseThrow().name().toLowerCase(java.util.Locale.ROOT),
                table.datasetUri());
        return Optional.of(ordinaryLimits == null
                ? new NativeDatasetFileLimits(64L * 1024 * 1024, 1024 * 1024, 4L * 1024 * 1024)
                : ordinaryLimits);
    }

    /** New original ordinary output selects the same hard per-file and aggregate roster limits. */
    static NativeDatasetFileLimits newOrdinaryLimits() {
        return new NativeDatasetFileLimits(64L * 1024 * 1024, 1024 * 1024, 4L * 1024 * 1024, 256);
    }

    @Override public Optional<ExactObjectRevision> nativeDatasetFileBaseRevision() {
        return Optional.ofNullable(ordinaryBaseManifestRevision);
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.SourceTableState> nativeDatasetFileSource() {
        return nativeDatasetFileLimits().map(ignored -> LanceCatalogStore.state(table));
    }

    @Override public java.util.List<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column>
            nativeDatasetFileColumns() {
        return nativeDatasetFileLimits().isPresent() ? table.columns().stream().map(LanceColumn::metadata).toList()
                : java.util.List.of();
    }

    @Override public NativeDatasetSchemaProfile nativeDatasetSchemaProfile() {
        return nativeDatasetFileLimits().isPresent()
                ? schemaProfile(table.datasetUri(), table.properties(), table.columns())
                : LanceRealtimeTableDeclaration.profile(table.properties(), table.columns());
    }

    static NativeDatasetSchemaProfile schemaProfile(String uri, java.util.Map<String, String> properties,
            java.util.List<LanceColumn> columns) {
        var profile = LanceRealtimeTableDeclaration.profile(properties, columns);
        return profile == NativeDatasetSchemaProfile.STANDARD
                && (uri.startsWith("s3://") || uri.startsWith("oss://"))
                && !LanceManagedBlobDeclaration.declared(properties)
                && columns.stream().anyMatch(column -> column.type() == org.pangrova.types.enums.PangrovaType.VECTOR)
                ? NativeDatasetSchemaProfile.ORDINARY_VECTOR : profile;
    }

    @Override public Optional<SchemaTableName> targetTable() { return Optional.of(table.table()); }
    @Override public String writeMode() { return mode; }
    @Override public Optional<TableIdentity> tableIdentity() { return table.tableIdentity(); }
    @Override public OptionalLong writeBaseSnapshotId() { return OptionalLong.of(table.version()); }
    @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() { return Optional.of(allocation); }
    @Override public String nativeWriteFileFormat() { return "lance"; }

    @Override public Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() {
        return Optional.ofNullable(acceptedBase);
    }

    private static boolean ordinaryMode(LanceTableHandle table, NativeWriteAllocation allocation, String mode) {
        if (allocation.operation().updatesStableRows()) {
            return table.supportsStableRowUpdate() && allocation.operation().name().equals(mode);
        }
        if ("INSERT".equals(mode)) {
            return allocation.operation() == (table.version() == 0
                    ? NativeWriteOperation.CREATE : NativeWriteOperation.APPEND);
        }
        return "OVERWRITE".equals(mode) && StorageObjectScope.remoteProvider(table.datasetUri()).isPresent()
                && (table.version() > 0 || table.datasetUri().startsWith("s3://"))
                && !LanceRealtimeTableDeclaration.declared(table.properties())
                && table.columns().stream().noneMatch(column ->
                        column.type() == org.pangrova.types.enums.PangrovaType.VECTOR)
                && allocation.operation() == (table.version() == 0
                        ? NativeWriteOperation.CREATE : NativeWriteOperation.OVERWRITE);
    }

    private static void validateMode(NativeWriteAllocation allocation, String mode) {
        boolean matches = switch (allocation.operation()) {
            case CREATE -> "INSERT".equals(mode) || "OVERWRITE".equals(mode);
            case APPEND -> "INSERT".equals(mode);
            case OVERWRITE, UPDATE, MERGE -> allocation.operation().name().equals(mode);
            case DELETE -> false;
        };
        if (!matches) {
            throw new IllegalArgumentException("Lance physical operation differs from SQL mode");
        }
    }
}
