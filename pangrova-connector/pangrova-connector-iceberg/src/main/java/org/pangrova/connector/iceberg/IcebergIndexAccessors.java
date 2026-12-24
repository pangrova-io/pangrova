package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.fs.IcebergSnapshotColumnValueReader;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.iceberg.fs.IcebergFileSystemAccessor;
import org.pangrova.connector.iceberg.index.IcebergFileStatistics;
import org.pangrova.connector.iceberg.index.IcebergNativeIndexEvaluator;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.enums.NativeIndexType;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Bundles all index-related capabilities for the Iceberg connector: file
 * system access, column value reads, native (min/max + bloom) index
 * evaluation, snapshot-aware metadata, data file listing, and per-file
 * statistics extraction.
 */
final class IcebergIndexAccessors implements ConnectorIndexCapabilities {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergIndexAccessors.class);

    private final Catalog catalog;
    private final FileIO fileIO;
    private final IcebergNativeIndexEvaluator nativeIndexEvaluator;
    private final IcebergCommitNotifier notifier;
    private final IcebergAcceptedReads reads;
    private final ConnectorSession session;

    IcebergIndexAccessors(Catalog catalog, FileIO fileIO,
                          IcebergNativeIndexEvaluator nativeIndexEvaluator,
                          IcebergCommitNotifier notifier, IcebergAcceptedReads reads) {
        this(catalog, fileIO, nativeIndexEvaluator, notifier, reads, null);
    }

    IcebergIndexAccessors forSession(ConnectorSession caller) {
        return new IcebergIndexAccessors(catalog, fileIO, nativeIndexEvaluator, notifier, reads,
                Objects.requireNonNull(caller));
    }

    private IcebergIndexAccessors(Catalog catalog, FileIO fileIO, IcebergNativeIndexEvaluator nativeIndexEvaluator,
            IcebergCommitNotifier notifier, IcebergAcceptedReads reads, ConnectorSession session) {
        this.session = session;
        this.catalog = catalog;
        this.fileIO = fileIO;
        this.nativeIndexEvaluator = nativeIndexEvaluator;
        this.notifier = notifier;
        this.reads = reads;
    }

    private void requireSchema(String schema) {
        if (session == null || !session.getSchema().equals(Optional.of(schema))) {
            throw new SecurityException("Iceberg index access differs from its authenticated schema");
        }
    }

    private boolean ordinary(IcebergTableHandle handle) {
        requireSchema(handle.schemaName());
        return !handle.capabilities().equals(IcebergTableHandle.RETAINED_READ_CAPABILITIES)
                && !reads.hasReceiptBackedPublication(new SchemaTableName(handle.schemaName(), handle.tableName()));
    }

    private Optional<IcebergRetainedIndexSnapshot> retained(ConnectorReadSelection source) {
        if (session == null || !(source.handle() instanceof IcebergTableHandle handle)
                || source.state() != ReadSnapshotState.SNAPSHOT || source.physicalOwner().isEmpty()
                || source.schemaIdentity().isEmpty() || handle.incrementalRange().isPresent()
                || !handle.properties().containsKey(IcebergAcceptedReads.MEMBERSHIP_PROPERTY)) {
            return Optional.empty();
        }
        requireSchema(handle.schemaName());
        var name = new SchemaTableName(handle.schemaName(), handle.tableName());
        return Optional.of(new IcebergRetainedIndexSnapshot(reads, session, name));
    }

    @Override
    public Optional<FileSystemAccessor> getFileSystemAccessor() {
        if (fileIO == null) {
            return Optional.empty();
        }
        return Optional.of(new IcebergFileSystemAccessor(fileIO));
    }

    @Override
    public Optional<ColumnValueReader> getColumnValueReader(
            ConnectorReadSelection source, List<SnapshotDataFile> requestedFiles) {
        var accepted = retained(source);
        if (accepted.isPresent()) return Optional.of(accepted.orElseThrow().reader(source, requestedFiles));
        if (!(source.handle() instanceof IcebergTableHandle handle) || !ordinary(handle)
                || source.state() != ReadSnapshotState.SNAPSHOT || source.schemaIdentity().isEmpty()
                || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        Table table = catalog.loadTable(TableIdentifier.of(handle.schemaName(), handle.tableName()));
        IcebergReadBinder.validate(table, handle, source);
        Schema schema = IcebergReadSchema.scanSchema(handle, table);
        var files = IcebergSnapshotAwareMetadata.selectedFiles(table,
                Long.toString(source.snapshotId().orElseThrow()), requestedFiles);
        return Optional.of(new IcebergSnapshotColumnValueReader(table.io(), schema, files));
    }

    @Override
    public Optional<List<SnapshotDataFile>> selectedScalarFiles(ConnectorReadSelection source) {
        var accepted = retained(source);
        if (accepted.isPresent()) return Optional.of(accepted.orElseThrow().files(source));
        if (!(source.handle() instanceof IcebergTableHandle handle) || !ordinary(handle)
                || (source.state() != ReadSnapshotState.SNAPSHOT && source.state() != ReadSnapshotState.EMPTY)
                || source.schemaIdentity().isEmpty() || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        Table table = catalog.loadTable(TableIdentifier.of(handle.schemaName(), handle.tableName()));
        IcebergReadBinder.validate(table, handle, source);
        return Optional.of(source.state() == ReadSnapshotState.EMPTY ? List.of()
                : IcebergSnapshotAwareMetadata.filesAtSnapshot(table,
                        Long.toString(source.snapshotId().orElseThrow())));
    }

    @Override
    public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection source) {
        var accepted = retained(source);
        if (accepted.isPresent()) return Optional.of(accepted.orElseThrow().owner(source));
        if (!(source.handle() instanceof IcebergTableHandle handle) || !ordinary(handle)
                || source.physicalOwner().isEmpty()
                || (source.state() != ReadSnapshotState.EMPTY && source.state() != ReadSnapshotState.SNAPSHOT)
                || source.schemaIdentity().isEmpty() || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        Table table = catalog.loadTable(TableIdentifier.of(handle.schemaName(), handle.tableName()));
        IcebergReadBinder.validate(table, handle, source);
        return source.physicalOwner();
    }

    @Override
    public boolean hasVisibilityIndependentScalarValues(ConnectorReadSelection source) {
        return source.handle() instanceof IcebergTableHandle handle && ordinary(handle)
                && source.state() == ReadSnapshotState.SNAPSHOT && source.schemaIdentity().isPresent()
                && handle.incrementalRange().isEmpty();
    }

    private boolean hasCompatibleFileValueContract(ConnectorReadSelection prior, ConnectorReadSelection target) {
        return hasVisibilityIndependentScalarValues(prior) && hasVisibilityIndependentScalarValues(target)
                && sameFieldNamespace(prior, target);
    }

    private static boolean sameFieldNamespace(ConnectorReadSelection prior, ConnectorReadSelection target) {
        return prior.schemaIdentity().equals(target.schemaIdentity())
                && prior.schemaIdentity().orElseThrow().stability()
                        == org.pangrova.connector.api.enums.FieldIdStability.NON_REUSABLE_NAMESPACE;
    }

    @Override
    public boolean canReuseScalarMappingValues(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> retainedFiles) {
        // The old API lacks complete inventory evidence for destructive reads.
        return hasCompatibleFileValueContract(prior, target)
                && IcebergPositionDeleteScalarReuse.hasNoLiveDeletes(catalog, prior, target);
    }

    @Override
    public boolean canReuseScalarMappingValues(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> priorFiles, List<SnapshotDataFile> targetFiles,
            List<SnapshotDataFile> retainedFiles) {
        var original = retained(prior);
        var next = retained(target);
        if (original.isPresent() || next.isPresent()) {
            if (original.isEmpty() || next.isEmpty()) return false;
            var source = original.orElseThrow();
            return source.name().equals(next.orElseThrow().name()) && sameFieldNamespace(prior, target)
                    && prior.physicalOwner().equals(target.physicalOwner())
                    && source.canReuseAfterAppend(prior, target, priorFiles, targetFiles, retainedFiles);
        }
        return hasCompatibleFileValueContract(prior, target)
                && IcebergPositionDeleteScalarReuse.provesOrdinary(
                        catalog, prior, target, priorFiles, targetFiles, retainedFiles);
    }

    @Override
    public boolean canReuseScalarMappingValuesAfterDelete(ConnectorReadSelection prior,
            ConnectorReadSelection target, List<SnapshotDataFile> priorFiles,
            List<SnapshotDataFile> targetFiles, List<SnapshotDataFile> retainedFiles) {
        return hasCompatibleFileValueContract(prior, target)
                && IcebergPositionDeleteScalarReuse.proves(
                        catalog, prior, target, priorFiles, targetFiles, retainedFiles);
    }

    @Override
    public List<NativeIndexCapability> nativeIndexCapabilities() {
        // Iceberg provides MIN_MAX for all columns (manifest bounds + Parquet footer)
        // and BLOOM_FILTER for configured columns
        return List.of(
                new NativeIndexCapability(
                        NativeIndexType.MIN_MAX,
                        List.of("*"),
                        "Iceberg manifest bounds + Parquet footer min/max statistics"),
                new NativeIndexCapability(
                        NativeIndexType.BLOOM_FILTER,
                        List.of(),
                        "Parquet SBBF bloom filters for configured columns")
        );
    }

    @Override
    public Optional<NativeIndexEvaluator> getNativeIndexEvaluator() {
        return Optional.of(nativeIndexEvaluator);
    }

    @Override
    public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(
            String schemaName, String tableName) {
        requireSchema(schemaName);
        var name = new SchemaTableName(schemaName, tableName);
        if (reads.hasReceiptBackedPublication(name)) {
            return session == null ? Optional.empty()
                    : Optional.of(new IcebergRetainedIndexSnapshot(reads, session, name));
        }
        return Optional.of(new IcebergSnapshotAwareMetadata(catalog, schemaName, tableName,
                () -> reads.requireOrdinaryTable(name)));
    }

    @Override
    public Optional<SnapshotPinProvider> getSnapshotPinProvider() {
        return Optional.of(new IcebergSnapshotPinProvider(catalog, reads, session));
    }

    SnapshotPinProvider retainedSnapshotPinProvider(ConnectorSession caller) {
        return new IcebergSnapshotPinProvider(catalog, reads, caller);
    }

    SnapshotPinProvider datasetSourceHoldPinProvider(ConnectorSession caller) {
        return new IcebergSnapshotPinProvider(catalog, reads, Objects.requireNonNull(caller), true);
    }

    @Override
    public List<String> listDataFiles(String catalogName, String schemaName, String tableName) {
        requireSchema(schemaName);
        if (!session.getCatalog().equals(Optional.of(catalogName))) {
            throw new SecurityException("Iceberg index access differs from its authenticated catalog");
        }
        var name = new SchemaTableName(schemaName, tableName);
        reads.requireOrdinaryTable(name);
        try {
            IcebergSnapshotAwareMetadata metadata =
                    new IcebergSnapshotAwareMetadata(catalog, schemaName, tableName,
                            () -> reads.requireOrdinaryTable(name));
            return metadata.currentSnapshotFiles()
                    .map(snapshot -> snapshot.files().stream().map(SnapshotDataFile::path).toList())
                    .orElseGet(List::of);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to list complete Iceberg data files for "
                            + schemaName + "." + tableName, e);
        }
    }

    /**
     * Extracts per-file column statistics (min/max/null count) from manifest
     * bounds for the requested data file paths.
     */
    List<DataFileStatistics> getFileStatistics(String schemaName, String tableName,
                                               List<String> dataFilePaths) {
        reads.requireOrdinaryTable(new SchemaTableName(schemaName, tableName));
        try {
            TableIdentifier tableId = TableIdentifier.of(schemaName, tableName);
            Table table = catalog.loadTable(tableId);
            Schema schema = table.schema();
            Set<String> targetPaths = new HashSet<>(dataFilePaths);
            Snapshot snapshot = table.currentSnapshot();
            if (snapshot == null) {
                return List.of();
            }
            return scanFileStatistics(table, schema, targetPaths, snapshot);
        } catch (Exception e) {
            LOG.warn("action=get_file_statistics_failed schema={} table={} error={}",
                    schemaName, tableName, e.getMessage());
            return List.of();
        }
    }

    List<DataFileStatistics> getFileStatistics(String schemaName, String tableName,
            String snapshotId, List<String> dataFilePaths) {
        reads.requireOrdinaryTable(new SchemaTableName(schemaName, tableName));
        Table table = catalog.loadTable(TableIdentifier.of(schemaName, tableName));
        Snapshot snapshot = table.snapshot(Long.parseLong(snapshotId));
        Integer schemaId = snapshot == null ? null : snapshot.schemaId();
        Schema schema = schemaId == null ? null : table.schemas().get(schemaId);
        if (schema == null) {
            return List.of();
        }
        try {
            return scanFileStatistics(table, schema, new HashSet<>(dataFilePaths), snapshot);
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Cannot read accepted Iceberg snapshot statistics", failure);
        }
    }

    private List<DataFileStatistics> scanFileStatistics(Table table, Schema schema,
                                                        Set<String> targetPaths, Snapshot snapshot)
            throws java.io.IOException {
        IcebergManifestCompatibility.requireSelected(table, snapshot);
        List<DataFileStatistics> result = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().useSnapshot(snapshot.snapshotId()).includeColumnStats().planFiles()) {
            for (FileScanTask task : tasks) {
                DataFile dataFile = task.file();
                String filePath = dataFile.path().toString();
                if (!targetPaths.contains(filePath)) {
                    continue;
                }
                result.add(IcebergFileStatistics.read(table, task, schema, snapshot.snapshotId()));
            }
        }
        return result;
    }

}
