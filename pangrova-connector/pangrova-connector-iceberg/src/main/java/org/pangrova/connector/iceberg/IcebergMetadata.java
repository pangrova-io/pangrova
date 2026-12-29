package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.enums.IcebergOriginalWriteMode;
import org.pangrova.connector.api.write.PreparedTableCreate;
import org.pangrova.connector.iceberg.write.IcebergInitialWriteIdentity;
import org.pangrova.connector.iceberg.write.IcebergPreparedTableCreate;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.enums.IcebergCommitCompletion;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.schema.IcebergSchemaBuilder;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.DeleteFilter;
import org.pangrova.connector.api.enums.DeletionMode;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.connector.api.enums.ConditionalBranchDropResult;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.common.file.CopyFilePublication;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.TypeUtil;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Iceberg metadata implementation delegating to real Iceberg Catalog API.
 * Acts as anti-corruption layer: Iceberg SDK types stay within this module.
 */
public class IcebergMetadata extends IcebergReadMetadata implements CopyFilePublicationMetadata,
        org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata,
        CompactionMaintenanceProvider {

    static final long DEFAULT_PIN_TTL_MS = 1_800_000L; // 30 minutes
    static final long DEFAULT_COMMIT_TIMEOUT_MS = 30_000L; // 30 seconds

    private final Catalog catalog;
    private final String catalogName;
    private final IcebergMaintenanceProcedures maintenanceProcedures;
    private final IcebergAcceptedReads acceptedPublications;
    private final IcebergCommitNotifier notifier;
    private final IcebergWriteCommitter writeCommitter;
    private final IcebergIndexAccessors indexAccessors;
    private final IcebergViewStore viewStore;
    private final Optional<ExternalSourceRegistrationService> externalRegistration;

    record HostPorts(IcebergAcceptedReads reads, Optional<ExternalSourceRegistrationService> externalRegistration) {}

    public IcebergMetadata(Catalog catalog, String catalogName) {
        this(catalog, catalogName, DEFAULT_PIN_TTL_MS, DEFAULT_COMMIT_TIMEOUT_MS, Set.of(), null);
    }

    public IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs) {
        this(catalog, catalogName, pinTtlMs, DEFAULT_COMMIT_TIMEOUT_MS, Set.of(), null);
    }

    public IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs, long commitTimeoutMs) {
        this(catalog, catalogName, pinTtlMs, commitTimeoutMs, Set.of(), null);
    }

    public IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs,
                           long commitTimeoutMs, Set<String> accessibleEncryptionKeys) {
        this(catalog, catalogName, pinTtlMs, commitTimeoutMs, accessibleEncryptionKeys, null);
    }

    /**
     * Creates a metadata instance with explicit pin TTL, commit timeout,
     * encryption-key access set, and optional FileIO override.
     */
    public IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs,
                           long commitTimeoutMs, Set<String> accessibleEncryptionKeys,
                           org.apache.iceberg.io.FileIO fileIO) {
        this(catalog, catalogName, pinTtlMs, commitTimeoutMs, accessibleEncryptionKeys, fileIO, false);
    }

    IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs,
                    long commitTimeoutMs, Set<String> accessibleEncryptionKeys,
                    org.apache.iceberg.io.FileIO fileIO, boolean exactTableNameLookup) {
        this(catalog, catalogName, pinTtlMs, commitTimeoutMs, accessibleEncryptionKeys, fileIO,
                exactTableNameLookup, new HostPorts(IcebergAcceptedReads.NONE, Optional.empty()));
    }

    IcebergMetadata(Catalog catalog, String catalogName, long pinTtlMs,
                    long commitTimeoutMs, Set<String> accessibleEncryptionKeys,
                    org.apache.iceberg.io.FileIO fileIO, boolean exactTableNameLookup, HostPorts ports) {
        super(catalog, catalogName, pinTtlMs, accessibleEncryptionKeys, exactTableNameLookup, ports.reads());
        this.externalRegistration = java.util.Objects.requireNonNull(ports.externalRegistration());
        this.catalog = catalog;
        this.catalogName = catalogName;
        this.maintenanceProcedures = new IcebergMaintenanceProcedures(catalog);
        this.acceptedPublications = ports.reads();
        this.notifier = new IcebergCommitNotifier(catalogName);
        this.writeCommitter = new IcebergWriteCommitter(catalog, catalogName, commitTimeoutMs, notifier);
        this.indexAccessors = new IcebergIndexAccessors(
                catalog, fileIO, nativeIndexEvaluator, notifier, ports.reads());
        this.viewStore = new IcebergViewStore(catalogName);
    }

    @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return externalRegistration;
    }

    @Override
    public ConnectorOutputTableHandle createTable(ConnectorSession session, ConnectorTableMetadata metadata) {
        return scopedSession(session, () -> createTableScoped(session, metadata));
    }
    private ConnectorOutputTableHandle createTableScoped(ConnectorSession session, ConnectorTableMetadata metadata) {
        return prepareCreateTable(session, metadata).commit();
    }

    @Override
    public PreparedTableCreate prepareCreateTable(ConnectorSession session, ConnectorTableMetadata metadata) {
        return scopedSession(session, () -> prepareCreateTableScoped(session, metadata));
    }
    private PreparedTableCreate prepareCreateTableScoped(ConnectorSession session, ConnectorTableMetadata metadata) {
        // The selected internal read identity never authorizes CREATE. Its native
        // writer must consume the original Raft-issued create allocation first.
        if (acceptedPublications.selectedInternal()) {
            throw new IllegalStateException("Internal Iceberg CREATE requires its original consumed allocation");
        }
        Map<String, String> declaredProperties = IcebergSchemaBuilder.declaredTableProperties(
                metadata.typedColumns(), metadata.properties());
        Schema schema = TypeUtil.assignIncreasingFreshIds(
                IcebergSchemaBuilder.buildIcebergSchema(metadata.typedColumns(), declaredProperties));
        TableIdentifier id = TableIdentifier.of(metadata.table().schema(), metadata.table().table());
        PartitionSpec spec = IcebergSchemaBuilder.buildPartitionSpec(schema, declaredProperties);
        IcebergManifestCompatibility.requireSpec(spec);
        org.apache.iceberg.SortOrder sortOrder = IcebergSchemaBuilder.buildSortOrder(schema, declaredProperties);
        Map<String, String> icebergProps =
                IcebergFormatVersions.creationProperties(schema, declaredProperties);
        // Configure order in the initial metadata; never publish an unsorted
        // intermediate table and run a second catalog transaction to alter it.
        var transaction = catalog.buildTable(id, schema).withPartitionSpec(spec)
                .withSortOrder(sortOrder).withProperties(icebergProps).createTransaction();
        return new IcebergPreparedTableCreate(metadata.table(), schema, transaction);
    }

    @Override
    public Optional<org.pangrova.connector.api.enums.ConnectorFormat> synchronousGeneratedWriteFormat(
            ConnectorSession session, Optional<ConnectorTableHandle> existingTable) {
        return scopedSession(session, () -> synchronousGeneratedWriteFormatScoped(session, existingTable));
    }
    private Optional<org.pangrova.connector.api.enums.ConnectorFormat> synchronousGeneratedWriteFormatScoped(
            ConnectorSession session, Optional<ConnectorTableHandle> existingTable) {
        if (existingTable.isPresent()) {
            // The actual table must use the original declaration-fenced ordinary SDK commit.
            writeTable(session, (IcebergTableHandle) existingTable.orElseThrow());
        } else if (catalog.getClass() != org.apache.iceberg.jdbc.JdbcCatalog.class) {
            // CREATE cannot claim a future table's local-Hadoop CAS or a custom SDK implementation.
            return Optional.empty();
        }
        return Optional.of(org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG);
    }

    @Override
    public boolean supportsOriginalSdkInsert(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> supportsOriginalSdkInsertScoped(session, table));
    }
    private boolean supportsOriginalSdkInsertScoped(ConnectorSession session, ConnectorTableHandle table) {
        return originalOutput(session, (IcebergTableHandle) table, IcebergOriginalWriteMode.APPEND).isPresent();
    }

    @Override
    public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> beginInsertScoped(session, table));
    }
    private ConnectorOutputTableHandle beginInsertScoped(ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        return originalOutput(session, handle, IcebergOriginalWriteMode.APPEND).orElseGet(
                () -> (IcebergOutputTableHandle) IcebergOutputHandles.forInsert(handle, writeTable(session, handle)));
    }

    private Optional<IcebergOutputTableHandle> originalOutput(
            ConnectorSession session, IcebergTableHandle handle, IcebergOriginalWriteMode mode) {
        var selected = acceptedPublications.lookup(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()), java.util.OptionalLong.empty());
        if (selected.isEmpty()) return originalInitialOutput(session, handle, mode);
        var parent = selected.orElseThrow();
        if (!handle.snapshotId().equals(Optional.of(parent.snapshot()))
                || !parent.tableRoot().equals(handle.tableLocation())
                || !parent.metadataUri().equals(handle.metadataFileLocation())
                || !IcebergTableHandle.READ_MODE_FULL.equals(handle.readMode())) {
            throw new IllegalArgumentException(
                    "Original Iceberg write must target its exact current accepted snapshot");
        }
        if (mode == IcebergOriginalWriteMode.CDC && parent.members().size()
                > org.pangrova.protocol.catalog.IcebergCdcReadParent.MAX_MEMBERS) {
            return Optional.empty();
        }
        return acceptedPublications.withTable(session, parent, table -> {
            var metadata = table.operations().current();
            if (metadata.formatVersion() != 2 || metadata.spec().isPartitioned()
                    || !metadata.encryptionKeys().isEmpty()) return Optional.empty();
            IcebergReadBinder.validateSelected(table, handle);
            IcebergManifestCompatibility.requireWrite(table, parent.snapshot());
            var result = (IcebergOutputTableHandle) switch (mode) {
                case APPEND -> IcebergOutputHandles.forInsert(handle, table);
                case OVERWRITE -> IcebergOutputHandles.forOverwrite(handle, table);
                case CDC -> IcebergOutputHandles.forMerge(handle, table);
            };
            if (mode == IcebergOriginalWriteMode.CDC) {
                org.pangrova.connector.iceberg.write.IcebergCdcPageSink.requireSupported(table, result);
            }
            return Optional.of(result.asOriginalPublication());
        });
    }

    @Override
    public ConnectorOutputTableHandle beginInitialInsert(ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.write.InitialWriteIdentity original) {
        return scopedSession(session, () -> beginInitialInsertScoped(session, table, original));
    }
    private ConnectorOutputTableHandle beginInitialInsertScoped(ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.write.InitialWriteIdentity original) {
        java.util.Objects.requireNonNull(original);
        var handle = (IcebergTableHandle) table;
        var selected = originalInitialOutput(session, handle, IcebergOriginalWriteMode.APPEND, Optional.of(original));
        if (selected.isPresent()) return selected.orElseThrow();
        // Ordinary catalog resolution still requires its original authority. Selected internal
        // deployments cannot use this path when their original first-write seed is absent.
        var physical = writeTable(session, handle);
        var m = ((org.apache.iceberg.HasTableOperations) physical).operations().current();
        requireInitialLayout(handle, m, original);
        return IcebergTableHandleFactory.outputFromMetadata(handle.schemaName(), handle.tableName(), m, m.schema());
    }

    private static void requireInitialLayout(IcebergTableHandle handle, org.apache.iceberg.TableMetadata m,
            org.pangrova.connector.api.write.InitialWriteIdentity original) {
        var name = new SchemaTableName(handle.schemaName(), handle.tableName());
        if (IcebergInitialWriteIdentity.capture(name, m).filter(original::equals).isEmpty()) {
            throw new IllegalStateException("Initial INSERT is not the physical table layout returned by CREATE");
        }
    }

    private Optional<IcebergOutputTableHandle> originalInitialOutput(
            ConnectorSession session, IcebergTableHandle handle, IcebergOriginalWriteMode mode) {
        return originalInitialOutput(session, handle, mode, Optional.empty());
    }

    private Optional<IcebergOutputTableHandle> originalInitialOutput(ConnectorSession session,
            IcebergTableHandle handle, IcebergOriginalWriteMode mode,
            Optional<org.pangrova.connector.api.write.InitialWriteIdentity> original) {
        if (mode != IcebergOriginalWriteMode.APPEND) return Optional.empty();
        var selected = acceptedPublications.initialWriteSeed(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()));
        if (selected.isEmpty()) return Optional.empty();
        var seed = selected.orElseThrow();
        if (handle.snapshotId().isPresent() || !seed.tableRoot().equals(handle.tableLocation())
                || !seed.metadataUri().equals(handle.metadataFileLocation())
                || !IcebergTableHandle.READ_MODE_FULL.equals(handle.readMode())) {
            throw new IllegalArgumentException("First original Iceberg write must target its exact empty CREATE seed");
        }
        return acceptedPublications.withInitialTable(session, seed, table -> {
            var metadata = table.operations().current();
            if (original.isPresent()) requireInitialLayout(handle, metadata, original.orElseThrow());
            if (metadata.spec().isPartitioned() || !metadata.sortOrder().isUnsorted()
                    || !metadata.encryptionKeys().isEmpty()) {
                if (original.isPresent()) {
                    throw new IllegalStateException("Selected Iceberg first-write layout is not supported");
                }
                return Optional.empty();
            }
            IcebergReadBinder.validateSelected(table, handle);
            var result = IcebergTableHandleFactory.outputFromMetadata(handle.schemaName(),
                    handle.tableName(), metadata, metadata.schema());
            return Optional.of(result.asOriginalPublication());
        });
    }

    @Override
    public ConnectorOutputTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> beginMergeScoped(session, table));
    }
    private ConnectorOutputTableHandle beginMergeScoped(ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        return IcebergOutputHandles.forMerge(handle, writeTable(session, handle));
    }

    @Override
    public boolean supportsCdcMutations() {
        return true;
    }

    @Override
    public ConnectorOutputTableHandle beginCdcMerge(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> beginCdcMergeScoped(session, table));
    }
    private ConnectorOutputTableHandle beginCdcMergeScoped(ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        var original = originalOutput(session, handle, IcebergOriginalWriteMode.CDC);
        if (original.isPresent()) return original.orElseThrow();
        Table target = writeTable(session, handle);
        IcebergOutputTableHandle output = (IcebergOutputTableHandle) IcebergOutputHandles.forMerge(handle, target);
        org.pangrova.connector.iceberg.write.IcebergCdcPageSink.requireSupported(target, output);
        return output;
    }

    @Override
    public boolean supportsOriginalSdkOverwrite(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> supportsOriginalSdkOverwriteScoped(session, table));
    }
    private boolean supportsOriginalSdkOverwriteScoped(ConnectorSession session, ConnectorTableHandle table) {
        return originalOutput(session, (IcebergTableHandle) table, IcebergOriginalWriteMode.OVERWRITE).isPresent();
    }

    @Override
    public ConnectorOutputTableHandle beginOverwrite(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> beginOverwriteScoped(session, table));
    }
    private ConnectorOutputTableHandle beginOverwriteScoped(ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        return originalOutput(session, handle, IcebergOriginalWriteMode.OVERWRITE).orElseGet(
                () -> (IcebergOutputTableHandle) IcebergOutputHandles.forOverwrite(
                        handle, writeTable(session, handle)));
    }

    @Override
    public ConnectorOutputTableHandle beginOverwrite(
            ConnectorSession session, ConnectorTableHandle table, Map<String, String> staticPartitions) {
        return scopedSession(session, () -> beginOverwriteScoped(session, table, staticPartitions));
    }
    private ConnectorOutputTableHandle beginOverwriteScoped(
            ConnectorSession session, ConnectorTableHandle table, Map<String, String> staticPartitions) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        return IcebergOutputHandles.forOverwrite(handle, writeTable(session, handle), staticPartitions);
    }

    @Override
    public ConnectorOutputTableHandle beginDelete(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> beginDeleteScoped(session, table));
    }
    private ConnectorOutputTableHandle beginDeleteScoped(ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        return IcebergOutputHandles.forDelete(handle, writeTable(session, handle));
    }

    private Table writeTable(ConnectorSession session, IcebergTableHandle handle) {
        requireOrdinaryMutation(session, handle);
        Table table = catalogTables.resolveTable(handle);
        if (catalog instanceof MetaIcebergCatalog && !handle.metadataFileLocation().equals(
                ((org.apache.iceberg.HasTableOperations) table).operations().current().metadataFileLocation())) {
            throw new IllegalArgumentException("Managed Iceberg writes require the exact current accepted snapshot");
        }
        IcebergDeclarationCommit.requireSupported(catalog, table);
        IcebergManifestCompatibility.requireWrite(table, -1L);
        return table;
    }

    private void requireOrdinaryMutation(ConnectorSession session, ConnectorTableHandle table) {
        var handle = (IcebergTableHandle) table;
        acceptedPublications.requireOrdinaryMutation(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()));
    }

    @Override
    public Optional<org.pangrova.connector.api.clustering.ClusteringMaintenance> clusteringMaintenance(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> clusteringMaintenanceScoped(session, table));
    }
    private Optional<org.pangrova.connector.api.clustering.ClusteringMaintenance> clusteringMaintenanceScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        if (acceptedPublications.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                java.util.OptionalLong.empty()).isPresent()) {
            return Optional.empty();
        }
        return Optional.of(new IcebergClusteringMaintenance(catalog, writeTable(session, handle), handle, notifier,
                session, acceptedPublications));
    }

    /** The exact accepted publication can use the original recorded Worker planner if provisioned. */
    @Override
    public boolean supportsQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> supportsQualifiedWorkerCompactionScoped(session, table));
    }
    private boolean supportsQualifiedWorkerCompactionScoped(ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof IcebergTableHandle handle && acceptedPublications.lookup(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()), java.util.OptionalLong.empty())
                .isPresent();
    }

    @Override
    public Optional<org.pangrova.connector.api.compaction.CompactionMaintenance> compactionMaintenance(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        return scopedSession(session, () -> compactionMaintenanceScoped(session, table, run));
    }
    private Optional<org.pangrova.connector.api.compaction.CompactionMaintenance> compactionMaintenanceScoped(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        if (acceptedPublications.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                java.util.OptionalLong.empty()).isPresent()) {
            return Optional.empty();
        }
        // Use the same official table policy as ordinary SDK COMPACT. The
        // effective policy is part of the immutable distributed plan identity.
        var selected = writeTable(session, handle);
        return Optional.of(IcebergCompactionMaintenance.configuredOrdinary(selected,
                () -> writeTable(session, handle), () -> {}));
    }

    @Override
    public DeletionMode deletionMode(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> deletionModeScoped(session, table));
    }
    private DeletionMode deletionModeScoped(ConnectorSession session, ConnectorTableHandle table) {
        return IcebergFormatVersions.deletionMode(catalogTables.resolveTable((IcebergTableHandle) table));
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(ConnectorSession session,
                                       ConnectorOutputTableHandle outputHandle,
                                       List<byte[]> fragments) {
        return finishDistributedWrite(session, outputHandle, fragments, null);
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle,
            List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        return IcebergCatalogSessionScope.publish(catalog, session, context,
                () -> finishDistributedWriteScoped(session, outputHandle, fragments, context));
    }
    private org.pangrova.connector.api.write.CommittedWrite finishDistributedWriteScoped(
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle,
            List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        var handle = (IcebergOutputTableHandle) outputHandle;
        String tenant = tenantId(session);
        acceptedPublications.requireOrdinaryMutation(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()));
        var table = requireDistributedWriteTarget(tenant, handle, fragments, context);
        return writeCommitter.finishDistributedWrite(table, handle, fragments, tenant, context).committed();
    }

    private Table requireDistributedWriteTarget(String tenantId, IcebergOutputTableHandle handle,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (context != null) {
            IcebergCommitHandleVerifier.requireMatches(handle, context);
            if (!tenantId.equals(context.tenantId())) {
                throw new IllegalArgumentException(
                        "Distributed write tenant does not match durable commit context");
            }
            if (handle.baseSnapshotId() != context.baseSnapshotId()) {
                throw new IllegalArgumentException(
                        "Distributed write handle does not match durable base snapshot");
            }
            String expectedFingerprint = WriteCommitFingerprint.compute(
                new WriteCommitFingerprint.Intent(
                        context.executionId(),
                        tenantId,
                        catalogName,
                        new SchemaTableName(handle.schemaName(), handle.tableName()).toString(),
                        handle.writeMode(),
                        handle.baseSnapshotId(),
                        context.writeOutputBinding(),
                        context.principal(),
                        context.authorizationReceipt(), context.copyFile(),
                        context.cdcSource()),
                fragments);
            if (!expectedFingerprint.equals(context.commitFingerprint())) {
                throw new IllegalArgumentException(
                        "Distributed write payload does not match durable commit fingerprint");
            }
        }
        TableIdentifier tableId = TableIdentifier.of(handle.schemaName(), handle.tableName());
        Table icebergTable = IcebergCatalogTables.resolveTable(catalog, tableId);
        if (!handle.tableUuid().equals(IcebergOutputHandles.tableUuid(icebergTable))) {
            throw new IllegalStateException(
                    "Iceberg table UUID changed since the distributed write was planned");
        }
        if (context != null && context.copyFile() != null
                && (!IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())
                || !handle.tableUuid().equals(context.copyFile().tableUuid()))) {
            throw new IllegalArgumentException("COPY claim does not match the Iceberg INSERT target");
        }
        IcebergManifestCompatibility.requireWrite(icebergTable, handle.baseSnapshotId());
        return icebergTable;
    }

    @Override
    public org.pangrova.connector.api.commit.NativeWritePublication finishDistributedWriteWithPublication(
            ConnectorSession session, ConnectorOutputTableHandle outputHandle,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        return IcebergCatalogSessionScope.publish(catalog, session, context, () ->
                finishDistributedWriteWithPublicationScoped(session, outputHandle, fragments, context));
    }
    private org.pangrova.connector.api.commit.NativeWritePublication finishDistributedWriteWithPublicationScoped(
            ConnectorSession session, ConnectorOutputTableHandle outputHandle,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        java.util.Objects.requireNonNull(context, "Required publication needs its exact commit context");
        var handle = (IcebergOutputTableHandle) outputHandle;
        String tenant = tenantId(session);
        acceptedPublications.requireOrdinaryMutation(session,
                new SchemaTableName(handle.schemaName(), handle.tableName()));
        var table = requireDistributedWriteTarget(tenant, handle, fragments, context);
        var completion = writeCommitter.finishDistributedWrite(table, handle, fragments, tenant, context);
        if (completion.completion() == IcebergCommitCompletion.VERIFIED_AFTER_TIMEOUT) {
            // The cancelled task may still use its SDK table after external verification.
            table = IcebergCatalogTables.resolveTable(catalog,
                    TableIdentifier.of(handle.schemaName(), handle.tableName()));
        }
        if (!handle.tableUuid().equals(IcebergOutputHandles.tableUuid(table))) {
            throw new IllegalStateException("Iceberg table UUID changed before required publication proof");
        }
        var snapshot = writeCommitter.publishedSnapshotOrCommitEmptyInsert(
                table, handle, completion.emptyInsert(), tenant, context);
        if (snapshot == null || snapshot.manifestListLocation() == null) {
            throw new IllegalStateException("Required Iceberg publication marker or manifest is absent");
        }
        var manifest = table.io().newInputFile(snapshot.manifestListLocation());
        byte[] checksum = java.util.HexFormat.of().parseHex(
                IcebergManifestReadSelector.digest(manifest, manifest.getLength()));
        return new org.pangrova.connector.api.commit.NativeWritePublication(
                new org.pangrova.connector.api.commit.NativeWriteFinalization(
                        org.pangrova.connector.api.enums.NativeWriteCommitOutcome.COMMITTED,
                        snapshot.snapshotId(), checksum),
                completion.committed());
    }

    @Override
    public CopyFilePublication confirmCopyFilePublication(
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle,
            DistributedWriteCommitContext context) {
        return scopedSession(session, () -> confirmCopyFilePublicationScoped(session, outputHandle, context));
    }
    private CopyFilePublication confirmCopyFilePublicationScoped(
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle,
            DistributedWriteCommitContext context) {
        if (context == null || context.copyFile() == null) {
            throw new IllegalArgumentException("COPY publication requires an exact claim binding");
        }
        IcebergOutputTableHandle handle = (IcebergOutputTableHandle) outputHandle;
        if (!handle.tableUuid().equals(context.copyFile().tableUuid())
                || !tenantId(session).equals(context.tenantId())
                || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode())) {
            throw new IllegalArgumentException("COPY publication target differs from its write intent");
        }
        Table table = IcebergCatalogTables.resolveTable(
                catalog, TableIdentifier.of(handle.schemaName(), handle.tableName()));
        if (!handle.tableUuid().equals(IcebergOutputHandles.tableUuid(table))) {
            throw new IllegalStateException("Iceberg table UUID changed before COPY publication proof");
        }
        org.apache.iceberg.Snapshot snapshot = IcebergDistributedCommitMarker.publishedSnapshot(table, context);
        if (snapshot == null) {
            throw new IllegalStateException("COPY Iceberg snapshot marker is absent or outcome is unknown");
        }
        return new CopyFilePublication(context.copyFile(), context.executionId(),
                context.commitFingerprint(), snapshot.snapshotId());
    }

    @Override
    public boolean supportsTargetedDelete() {
        return true;
    }

    @Override
    public boolean supportsAutomaticMaterializationRetirement() {
        return !(catalog instanceof MetaIcebergCatalog);
    }

    @Override
    public void retireMaterializationOutput(ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.table.TableIdentity allocation, java.util.OptionalLong snapshot) {
        scopedSession(session, () -> retireMaterializationOutputScoped(session, table, allocation, snapshot));
    }
    private void retireMaterializationOutputScoped(ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.table.TableIdentity allocation, java.util.OptionalLong snapshot) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.retireMaterialization(catalog, (IcebergTableHandle) table, allocation, snapshot);
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle table) {
        scopedSession(session, () -> dropTableScoped(session, table));
    }
    private void dropTableScoped(ConnectorSession session, ConnectorTableHandle table) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.dropTable(catalog, (IcebergTableHandle) table);
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
        scopedSession(session, () -> createSchemaScoped(session, schemaName, properties));
    }
    private void createSchemaScoped(ConnectorSession session, String schemaName, Map<String, String> properties) {
        IcebergDdlOperations.createSchema(catalog, schemaName, properties);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName) {
        scopedSession(session, () -> dropSchemaScoped(session, schemaName));
    }
    private void dropSchemaScoped(ConnectorSession session, String schemaName) {
        IcebergDdlOperations.dropSchema(catalog, schemaName);
    }

    @Override
    public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        return scopedSession(session, () -> schemaPropertiesScoped(session, schemaName));
    }
    private Optional<Map<String, String>> schemaPropertiesScoped(ConnectorSession session, String schemaName) {
        return IcebergDdlOperations.schemaProperties(catalog, schemaName);
    }

    @Override
    public SchemaPropertyMutation alterSchemaProperties(
            ConnectorSession session, String schemaName,
            Map<String, String> updates, List<String> removals) {
        return scopedSession(session, () -> alterSchemaPropertiesScoped(session, schemaName, updates, removals));
    }
    private SchemaPropertyMutation alterSchemaPropertiesScoped(
            ConnectorSession session, String schemaName,
            Map<String, String> updates, List<String> removals) {
        return IcebergDdlOperations.alterSchemaProperties(catalog, schemaName, updates, removals);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType) {
        scopedSession(session, () -> addColumnScoped(session, table, columnName, columnType));
    }
    private void addColumnScoped(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.addColumn(catalog, (IcebergTableHandle) table, columnName, columnType);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType, Object defaultValue) {
        scopedSession(session, () -> addColumnScoped(session, table, columnName, columnType, defaultValue));
    }
    private void addColumnScoped(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType, Object defaultValue) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.addColumn(
                catalog, (IcebergTableHandle) table, columnName, columnType, defaultValue);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        scopedSession(session, () -> addColumnScoped(session, table, column, structuralProperties, defaultValue));
    }
    private void addColumnScoped(ConnectorSession session, ConnectorTableHandle table,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.addDeclaredColumn(
                catalog, (IcebergTableHandle) table, column, structuralProperties, defaultValue);
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle table,
                           String columnName) {
        scopedSession(session, () -> dropColumnScoped(session, table, columnName));
    }
    private void dropColumnScoped(ConnectorSession session, ConnectorTableHandle table,
                           String columnName) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.dropColumn(catalog, (IcebergTableHandle) table, columnName);
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle table,
                             String oldName, String newName) {
        scopedSession(session, () -> renameColumnScoped(session, table, oldName, newName));
    }
    private void renameColumnScoped(ConnectorSession session, ConnectorTableHandle table,
                             String oldName, String newName) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.renameColumn(catalog, (IcebergTableHandle) table, oldName, newName);
    }

    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle table,
                            String newSchemaName, String newTableName) {
        scopedSession(session, () -> renameTableScoped(session, table, newSchemaName, newTableName));
    }
    private void renameTableScoped(ConnectorSession session, ConnectorTableHandle table,
                            String newSchemaName, String newTableName) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.renameTable(catalog, (IcebergTableHandle) table, newSchemaName, newTableName);
    }

    @Override
    public void changeColumnType(ConnectorSession session, ConnectorTableHandle table,
                                 String columnName, PangrovaType newType) {
        scopedSession(session, () -> changeColumnTypeScoped(session, table, columnName, newType));
    }
    private void changeColumnTypeScoped(ConnectorSession session, ConnectorTableHandle table,
                                 String columnName, PangrovaType newType) {
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.changeColumnType(catalog, (IcebergTableHandle) table, columnName, newType.name());
    }

    @Override
    public void setPartitionSpec(ConnectorSession session, ConnectorTableHandle table,
                                 List<PartitionTransform> transforms) {
        scopedSession(session, () -> setPartitionSpecScoped(session, table, transforms));
    }
    private void setPartitionSpecScoped(ConnectorSession session, ConnectorTableHandle table,
                                 List<PartitionTransform> transforms) {
        List<Map.Entry<String, List<String>>> entries = transforms.stream()
                .map(t -> Map.entry(
                        t.functionName() != null ? t.functionName() : "",
                        t.arguments()))
                .toList();
        requireOrdinaryMutation(session, table);
        IcebergDdlOperations.setPartitionSpec(catalog, (IcebergTableHandle) table, entries);
    }

    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public void deleteByFilter(ConnectorSession session,
                                ConnectorTableHandle table,
                                DeleteFilter filter) {
        scopedSession(session, () -> deleteByFilterScoped(session, table, filter));
    }
    private void deleteByFilterScoped(ConnectorSession session,
                                ConnectorTableHandle table,
                                DeleteFilter filter) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        writeCommitter.deleteByFilter(writeTable(session, handle), handle, filter, tenantId(session));
    }

    private static String tenantId(ConnectorSession session) {
        java.util.Objects.requireNonNull(session, "session must not be null");
        String tenantId = session.getProperties().get("tenant_id");
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenant_id connector session property is required");
        }
        return tenantId;
    }

    /** Returns the underlying Iceberg catalog for direct metadata access. */
    public Catalog catalog() {
        return catalog;
    }

    // --- Index SPI overrides ---

    /** Registers the connector's internal lifecycle callback without a data session. */
    public void registerCommitListener(CommitListener listener) {
        notifier.registerCommitListener(listener);
    }

    /** Registers a callback to invalidate the split manager's manifest cache on commit. */
    void setSplitCacheInvalidator(Consumer<String> invalidator) {
        notifier.setSplitCacheInvalidator(invalidator);
    }

    @Override
    public Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
        return scopedSession(session, () -> getScopedIndexSupportScoped(session));
    }
    private Optional<ConnectorIndexCapabilities> getScopedIndexSupportScoped(ConnectorSession session) {
        if (session == null || session.getUser() == null || session.getUser().isBlank()
                || !session.getCatalog().equals(Optional.of(catalogName)) || session.getSchema().isEmpty()
                || session.getSchema().orElseThrow().isBlank()
                || session.getProperties().getOrDefault("tenant_id", "").isBlank()) {
            throw new SecurityException("Iceberg index access requires its authenticated catalog/schema scope");
        }
        return Optional.of(indexAccessors.forSession(session));
    }

    @Override
    public Set<RetainedSnapshotUse> retainedSnapshotUses(ConnectorSession session, ConnectorReadSelection selected) {
        return scopedSession(session, () -> retainedSnapshotUsesScoped(session, selected));
    }
    private Set<RetainedSnapshotUse> retainedSnapshotUsesScoped(
            ConnectorSession session, ConnectorReadSelection selected) {
        if (selected.handle() instanceof IcebergTableHandle && selected.state() == ReadSnapshotState.SNAPSHOT
                && selected.handle().incrementalRange().isEmpty()) {
            return Set.of(RetainedSnapshotUse.DIRECT_READ, RetainedSnapshotUse.MATERIALIZATION_INPUT);
        }
        return Set.of();
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider> getRetainedSnapshotPinProvider(
            ConnectorSession session) {
        return scopedSession(session, () -> getRetainedSnapshotPinProviderScoped(session));
    }
    private Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider> getRetainedSnapshotPinProviderScoped(
            ConnectorSession session) {
        return Optional.of(indexAccessors.retainedSnapshotPinProvider(session));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider>
            getDatasetSourceHoldPinProvider(ConnectorSession session) {
        return scopedSession(session, () -> getDatasetSourceHoldPinProviderScoped(session));
    }
    private Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider>
            getDatasetSourceHoldPinProviderScoped(ConnectorSession session) {
        return Optional.of(indexAccessors.datasetSourceHoldPinProvider(session));
    }

    @Override
    public void createBranch(ConnectorSession session, ConnectorTableHandle table, String branchName,
            org.pangrova.connector.api.metadata.BranchCreationOptions options) {
        scopedSession(session, () -> createBranchScoped(session, table, branchName, options));
    }
    private void createBranchScoped(ConnectorSession session, ConnectorTableHandle table, String branchName,
            org.pangrova.connector.api.metadata.BranchCreationOptions options) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        requireOrdinaryMutation(session, table);
        IcebergRefOperations.createBranch(catalogTables.resolveTable(handle), handle, branchName, options);
    }

    @Override
    public void dropBranch(ConnectorSession session, ConnectorTableHandle table, String branchName) {
        scopedSession(session, () -> dropBranchScoped(session, table, branchName));
    }
    private void dropBranchScoped(ConnectorSession session, ConnectorTableHandle table, String branchName) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        requireOrdinaryMutation(session, table);
        IcebergRefOperations.dropBranch(catalogTables.resolveTable(handle), handle, branchName);
    }

    @Override
    public ConditionalBranchDropResult dropBranchIfSnapshotMatches(
            ConnectorSession session, ConnectorTableHandle table,
            String branchName, long expectedSnapshotId) {
        return scopedSession(session, () ->
                dropBranchIfSnapshotMatchesScoped(session, table, branchName, expectedSnapshotId));
    }
    private ConditionalBranchDropResult dropBranchIfSnapshotMatchesScoped(
            ConnectorSession session, ConnectorTableHandle table,
            String branchName, long expectedSnapshotId) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        requireOrdinaryMutation(session, table);
        return IcebergRefOperations.dropBranchIfSnapshotMatches(
                catalog, catalogTables.resolveTable(handle), handle, branchName, expectedSnapshotId);
    }

    @Override
    public void createTag(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        scopedSession(session, () -> createTagScoped(session, table, tagName));
    }
    private void createTagScoped(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        requireOrdinaryMutation(session, table);
        IcebergRefOperations.createTag(catalogTables.resolveTable(handle), handle, tagName);
    }

    @Override
    public void dropTag(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        scopedSession(session, () -> dropTagScoped(session, table, tagName));
    }
    private void dropTagScoped(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        requireOrdinaryMutation(session, table);
        IcebergRefOperations.dropTag(catalogTables.resolveTable(handle), handle, tagName);
    }

    @Override
    public Optional<ConnectorTableHandle> applyFilter(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.Constraint constraint) {
        return scopedSession(session, () -> applyFilterScoped(session, table, constraint));
    }
    private Optional<ConnectorTableHandle> applyFilterScoped(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.Constraint constraint) {
        if (constraint.getDomains().isEmpty()) {
            return Optional.empty();
        }
        // Iceberg absorbs the filter into scan planning (partition pruning + file-level
        // min/max); returning the same handle signals the engine the filter was accepted.
        return Optional.of(table);
    }

    @Override
    public Optional<ConnectorTableHandle> applyLimit(
            ConnectorSession session, ConnectorTableHandle table, long limit) {
        return scopedSession(session, () -> applyLimitScoped(session, table, limit));
    }
    private Optional<ConnectorTableHandle> applyLimitScoped(
            ConnectorSession session, ConnectorTableHandle table, long limit) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        if (handle.hasLimit() && handle.pushedLimit() <= limit) {
            return Optional.empty();
        }
        return Optional.of(handle.withLimit(limit));
    }

    @Override
    public Optional<ConnectorTableHandle> applyTopN(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.TopNInfo topN) {
        return scopedSession(session, () -> applyTopNScoped(session, table, topN));
    }
    private Optional<ConnectorTableHandle> applyTopNScoped(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.TopNInfo topN) {
        // Iceberg does not support sorted scans at the storage layer, so the engine
        // must still perform the sort. However, the limit portion of the top-N can be
        // absorbed to reduce the number of rows read from the source.
        return applyLimit(session, table, topN.topN());
    }

    @Override
    public void createView(ConnectorSession session, SchemaTableName viewName, String sql,
            org.pangrova.connector.api.enums.ViewCreateMode mode) {
        scopedSession(session, () -> createViewScoped(session, viewName, sql, mode));
    }
    private void createViewScoped(ConnectorSession session, SchemaTableName viewName, String sql,
            org.pangrova.connector.api.enums.ViewCreateMode mode) {
        viewStore.create(viewName, sql, mode);
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName viewName, boolean ifExists) {
        scopedSession(session, () -> dropViewScoped(session, viewName, ifExists));
    }
    private void dropViewScoped(ConnectorSession session, SchemaTableName viewName, boolean ifExists) {
        viewStore.drop(viewName, ifExists);
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName) {
        return scopedSession(session, () -> listViewsScoped(session, schemaName));
    }
    private List<SchemaTableName> listViewsScoped(ConnectorSession session, Optional<String> schemaName) {
        return viewStore.list(schemaName);
    }

    @Override
    public Optional<String> getViewDefinition(ConnectorSession session, SchemaTableName viewName) {
        return scopedSession(session, () -> getViewDefinitionScoped(session, viewName));
    }
    private Optional<String> getViewDefinitionScoped(ConnectorSession session, SchemaTableName viewName) {
        return viewStore.definition(viewName);
    }

    @Override
    public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> snapshotExpirationArgumentPolicyScoped(session, table));
    }
    private Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicyScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.of(SnapshotExpirationArgumentPolicy.countAndCutoff());
    }

    @Override
    public List<org.pangrova.types.value.TypedRow> executeProcedure(
            ConnectorSession session, String procedureName,
            Map<String, String> arguments) {
        return scopedSession(session, () -> executeProcedureScoped(session, procedureName, arguments));
    }
    private List<org.pangrova.types.value.TypedRow> executeProcedureScoped(
            ConnectorSession session, String procedureName,
            Map<String, String> arguments) {
        return executeMaintenance(session, procedureName, arguments, null);
    }

    @Override
    public List<org.pangrova.types.value.TypedRow> executeRetention(ConnectorSession session, String procedureName,
            Map<String, String> arguments, ConnectorMaintenanceRun run, Runnable requireAuthority) {
        return scopedSession(session, () ->
                executeRetentionScoped(session, procedureName, arguments, run, requireAuthority));
    }
    private List<org.pangrova.types.value.TypedRow> executeRetentionScoped(
            ConnectorSession session, String procedureName, Map<String, String> arguments,
            ConnectorMaintenanceRun run, Runnable requireAuthority) {
        java.util.Objects.requireNonNull(run);
        requireAuthority.run();
        var target = IcebergMaintenanceProcedures.requireTableName(arguments);
        var id = IcebergMaintenanceProcedures.tableIdentifier(target);
        var name = new SchemaTableName(id.namespace().toString(), id.name());
        // The accepted-publication rewrite guard must remain in place. A retention lease is not
        // a controlled compaction reservation and cannot confer access to enrolled publications.
        return acceptedPublications.runRewrite(session, name, null,
                () -> maintenanceProcedures.executeRetention(procedureName, arguments, run, requireAuthority),
                snapshot -> {
                    throw new UnsupportedOperationException(procedureName
                            + " is not supported for an accepted Iceberg table");
                });
    }

    @Override
    public List<org.pangrova.types.value.TypedRow> executeCompaction(ConnectorSession session,
            Map<String, String> arguments, ConnectorMaintenanceRun run) {
        return scopedSession(session, () -> executeCompactionScoped(session, arguments, run));
    }
    private List<org.pangrova.types.value.TypedRow> executeCompactionScoped(ConnectorSession session,
            Map<String, String> arguments, ConnectorMaintenanceRun run) {
        return executeMaintenance(session, "compact", arguments, java.util.Objects.requireNonNull(run));
    }

    private List<org.pangrova.types.value.TypedRow> executeMaintenance(ConnectorSession session, String procedureName,
            Map<String, String> arguments, ConnectorMaintenanceRun run) {
        if (Set.of("compact", "rewrite_manifests", "expire_snapshots", "remove_orphan_files",
                "rollback_to_snapshot", "set_current_snapshot", "cherrypick_snapshot")
                .contains(procedureName.toLowerCase(java.util.Locale.ROOT))) {
            var target = IcebergMaintenanceProcedures.requireTableName(arguments);
            var id = IcebergMaintenanceProcedures.tableIdentifier(target);
            var name = new SchemaTableName(id.namespace().toString(), id.name());
            long start = System.nanoTime();
            return acceptedPublications.runRewrite(session, name, run,
                    () -> maintenanceProcedures.execute(procedureName, arguments), snapshot -> {
                        if ("compact".equalsIgnoreCase(procedureName)
                                && !acceptedPublications.withTable(session, snapshot,
                                    table -> requiresCompact(table, run))) {
                            var empty = new IcebergCompactionExecutor.CompactionSummary(0, 0, 0L, 0L, 0);
                            return IcebergMaintenanceProcedures.compactResult(target, empty,
                                    java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                        }
                        throw new UnsupportedOperationException(procedureName
                                + " is not supported for an accepted Iceberg table; only compact has a "
                                + "receipt-backed publication path");
                    });
        }
        return maintenanceProcedures.execute(procedureName, arguments);
    }

    private static boolean requiresCompact(org.apache.iceberg.BaseTable table, ConnectorMaintenanceRun run) {
        if (run != null && !run.versionBefore().equals(
                IcebergReadBinder.currentVersion(table.operations().current()).token())) {
            throw new IllegalStateException("Iceberg compaction parent differs from its admitted maintenance run");
        }
        return IcebergCompactionExecutor.requiresRewrite(table);
    }

}
