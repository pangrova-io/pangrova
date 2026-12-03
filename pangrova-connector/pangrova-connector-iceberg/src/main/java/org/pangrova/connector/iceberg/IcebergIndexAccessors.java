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
import org.pangrova.connector.iceberg.index.IcebergNativeIndexEvaluator;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.enums.NativeIndexType;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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

    IcebergIndexAccessors(Catalog catalog, FileIO fileIO,
                          IcebergNativeIndexEvaluator nativeIndexEvaluator,
                          IcebergCommitNotifier notifier, IcebergAcceptedReads reads) {
        this.catalog = catalog;
        this.fileIO = fileIO;
        this.nativeIndexEvaluator = nativeIndexEvaluator;
        this.notifier = notifier;
        this.reads = reads;
    }

    private boolean ordinary(IcebergTableHandle handle) {
        return !handle.capabilities().equals(IcebergTableHandle.RETAINED_READ_CAPABILITIES)
                && !reads.hasReceiptBackedPublication(new SchemaTableName(handle.schemaName(), handle.tableName()));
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
                && prior.schemaIdentity().equals(target.schemaIdentity())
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
        var name = new SchemaTableName(schemaName, tableName);
        if (reads.hasReceiptBackedPublication(name)) return Optional.empty();
        return Optional.of(new IcebergSnapshotAwareMetadata(catalog, schemaName, tableName,
                () -> reads.requireOrdinaryTable(name)));
    }

    @Override
    public Optional<SnapshotPinProvider> getSnapshotPinProvider() {
        return Optional.of(new IcebergSnapshotPinProvider(catalog, reads, null));
    }

    SnapshotPinProvider retainedSnapshotPinProvider(ConnectorSession session) {
        return new IcebergSnapshotPinProvider(catalog, reads, session);
    }

    SnapshotPinProvider qualificationSnapshotPinProvider(ConnectorSession session) {
        return new IcebergSnapshotPinProvider(catalog, reads, Objects.requireNonNull(session), true);
    }

    @Override
    public List<String> listDataFiles(String catalogName, String schemaName, String tableName) {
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
                long liveRowCount = IcebergFileStatisticsReader.liveRowCount(table, task);
                List<FileColumnStatistics> colStats =
                        extractColumnStatistics(dataFile, schema, liveRowCount);
                result.add(new DataFileStatistics(
                        filePath,
                        String.valueOf(snapshot.snapshotId()),
                        liveRowCount,
                        dataFile.fileSizeInBytes(),
                        colStats));
            }
        }
        return result;
    }

    private static List<FileColumnStatistics> extractColumnStatistics(
            DataFile dataFile, Schema schema, long liveRowCount) {
        Map<Integer, ByteBuffer> lowerBounds = dataFile.lowerBounds();
        Map<Integer, ByteBuffer> upperBounds = dataFile.upperBounds();
        Map<Integer, Long> nullCounts = dataFile.nullValueCounts();
        List<FileColumnStatistics> stats = new ArrayList<>();

        if (lowerBounds == null || upperBounds == null) {
            return stats;
        }

        for (Types.NestedField field : schema.columns()) {
            FileColumnStatistics columnStats = buildColumnStatistics(
                    field, lowerBounds, upperBounds, nullCounts, liveRowCount);
            if (columnStats != null) {
                stats.add(columnStats);
            }
        }
        return stats;
    }

    private static FileColumnStatistics buildColumnStatistics(
            Types.NestedField field,
            Map<Integer, ByteBuffer> lowerBounds,
            Map<Integer, ByteBuffer> upperBounds,
            Map<Integer, Long> nullCounts,
            long liveRowCount) {
        int fieldId = field.fieldId();
        ByteBuffer lowerBuf = lowerBounds.get(fieldId);
        ByteBuffer upperBuf = upperBounds.get(fieldId);
        if (lowerBuf == null || upperBuf == null) {
            return null;
        }
        Comparable<?> minVal = convertBound(field.type(), lowerBuf);
        Comparable<?> maxVal = convertBound(field.type(), upperBuf);
        if (minVal == null || maxVal == null) {
            return null;
        }
        long nullCount = nullCounts != null && nullCounts.containsKey(fieldId)
                ? nullCounts.get(fieldId) : 0L;
        return new FileColumnStatistics(
                field.name(), minVal, maxVal, nullCount,
                liveRowCount, 0L, 0L);
    }

    private static Comparable<?> convertBound(Type type, ByteBuffer buffer) {
        try {
            return (Comparable<?>) Conversions.fromByteBuffer(type, buffer);
        } catch (Exception e) {
            return null;
        }
    }
}
