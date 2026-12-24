package org.pangrova.connector.paimon;

import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.paimon.fs.PaimonColumnValueReader;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;

import java.util.List;
import java.util.Optional;

/**
 * Bundles all index-related capabilities for the Paimon connector.
 * Delegates to the enclosing {@link PaimonMetadata}.
 */
final class PaimonIndexCapabilities implements ConnectorIndexCapabilities {

    private final PaimonMetadata metadata;
    private final Catalog catalog;
    private final PaimonIndexScope scope;

    PaimonIndexCapabilities(PaimonMetadata metadata, Catalog catalog, PaimonIndexScope scope) {
        this.metadata = metadata;
        this.catalog = catalog;
        this.scope = java.util.Objects.requireNonNull(scope);
    }

    @Override
    public Optional<FileSystemAccessor> getFileSystemAccessor() {
        return metadata.getFileSystemAccessor();
    }

    @Override
    public Optional<ColumnValueReader> getColumnValueReader(
            ConnectorReadSelection source, List<SnapshotDataFile> requestedFiles) {
        if (!(source.handle() instanceof PaimonTableHandle handle)
                || source.state() != ReadSnapshotState.SNAPSHOT || source.schemaIdentity().isEmpty()
                || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        scope.require(handle);
        var table = PaimonReadBinder.requireSelectedTable(PaimonReadBinder.load(catalog, handle), handle);
        if (!(table instanceof AppendOnlyFileStoreTable) && !(table instanceof PrimaryKeyFileStoreTable)) {
            return Optional.empty();
        }
        var snapshot = PaimonReadBinder.validateSelected(table, handle, source.sourceIdentity());
        if (snapshot == null || snapshot.id() != source.snapshotId().orElseThrow()) {
            throw new IllegalStateException("Selected Paimon scalar source identity differs");
        }
        return Optional.of(new PaimonColumnValueReader(
                PaimonSnapshotScanView.open(table, handle, snapshot), snapshot.id(), requestedFiles));
    }

    @Override
    public Optional<List<SnapshotDataFile>> selectedScalarFiles(ConnectorReadSelection source) {
        if (!(source.handle() instanceof PaimonTableHandle handle)
                || (source.state() != ReadSnapshotState.SNAPSHOT && source.state() != ReadSnapshotState.EMPTY)
                || source.schemaIdentity().isEmpty() || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        scope.require(handle);
        var table = PaimonReadBinder.requireSelectedTable(PaimonReadBinder.load(catalog, handle), handle);
        if (!(table instanceof AppendOnlyFileStoreTable) && !(table instanceof PrimaryKeyFileStoreTable)) {
            return Optional.empty();
        }
        if (source.state() == ReadSnapshotState.EMPTY) {
            PaimonReadBinder.validate(catalog, source);
            return Optional.of(List.of());
        }
        var snapshot = PaimonReadBinder.validateSelected(table, handle, source.sourceIdentity());
        if (snapshot == null || snapshot.id() != source.snapshotId().orElseThrow()) {
            throw new IllegalStateException("Selected Paimon scalar source identity differs");
        }
        return Optional.of(PaimonSnapshotAwareMetadata.selectedFiles(
                PaimonSnapshotScanView.open(table, handle, snapshot), snapshot.id()));
    }

    @Override
    public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection source) {
        if (!(source.handle() instanceof PaimonTableHandle handle)
                || source.physicalOwner().isEmpty()
                || (source.state() != ReadSnapshotState.EMPTY && source.state() != ReadSnapshotState.SNAPSHOT)
                || source.schemaIdentity().isEmpty() || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        scope.require(handle);
        var table = PaimonReadBinder.requireSelectedTable(PaimonReadBinder.load(catalog, handle), handle);
        // The existing empty transcript contains no independent branch token.
        // Do not infer authority across arbitrary branch namespaces.
        if (!"main".equals(table.snapshotManager().branch())) return Optional.empty();
        PaimonReadBinder.validate(catalog, source);
        return source.physicalOwner();
    }

    @Override
    public boolean canReuseScalarMappingValues(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> retainedFiles) {
        if (!(prior.handle() instanceof PaimonTableHandle first)
                || !(target.handle() instanceof PaimonTableHandle second)) return false;
        scope.require(first);
        scope.require(second);
        return PaimonAppendScalarReuse.proves(catalog, prior, target, retainedFiles);
    }

    @Override
    public List<NativeIndexCapability> nativeIndexCapabilities() {
        return metadata.nativeIndexCapabilities();
    }

    @Override
    public Optional<NativeIndexEvaluator> getNativeIndexEvaluator() {
        return metadata.getNativeIndexEvaluator();
    }

    @Override
    public Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(
            String schemaName, String tableName) {
        scope.require(scope.catalog(), schemaName);
        return metadata.getSnapshotAwareMetadata(schemaName, tableName);
    }

    @Override
    public List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getFileStatistics(
            String targetCatalog, String schema, String table, String snapshotId, List<String> paths) {
        scope.require(targetCatalog, schema);
        return PaimonIndexAccessors.getFileStatistics(catalog, schema, table, snapshotId, paths);
    }

    @Override
    public List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getSelectedFileStatistics(
            ConnectorReadSelection source, List<String> paths) {
        if (!(source.handle() instanceof PaimonTableHandle handle)
                || source.state() != ReadSnapshotState.SNAPSHOT || source.schemaIdentity().isEmpty()
                || handle.incrementalRange().isPresent()) {
            return List.of();
        }
        scope.require(handle);
        var table = PaimonReadBinder.requireSelectedTable(PaimonReadBinder.load(catalog, handle), handle);
        var snapshot = PaimonReadBinder.validateSelected(table, handle, source.sourceIdentity());
        if (snapshot == null || snapshot.id() != source.snapshotId().orElseThrow()
                || source.physicalOwner().filter(owner -> !"main".equals(table.snapshotManager().branch())
                        || !owner.identity().equals(PaimonReadBinder.identity(table, null))).isPresent()) {
            throw new IllegalStateException("Selected Paimon statistics source identity differs");
        }
        var selected = PaimonSnapshotScanView.open(table, handle, snapshot);
        return PaimonIndexAccessors.readSelectedStatistics(selected, Long.toString(snapshot.id()), paths);
    }

    @Override
    public Optional<SnapshotPinProvider> getSnapshotPinProvider() {
        return Optional.of(new PaimonSnapshotPinProvider(catalog, scope));
    }

    @Override
    public List<String> listDataFiles(String targetCatalogName, String schemaName, String tableName) {
        scope.require(targetCatalogName, schemaName);
        return metadata.listDataFiles(targetCatalogName, schemaName, tableName);
    }
}
