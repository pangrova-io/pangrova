package org.pangrova.coordinator.indexing.connector;

import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.indexing.api.evaluation.CatalogIndexEvaluation;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.descriptor.IndexTypeCompatibility;
import org.pangrova.indexing.api.exception.ScalarIndexValueContractException;

import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Resolves connector-specific accessors (FileSystemAccessor, ColumnValueReader,
 * NativeIndexEvaluator) from the catalog registry.
 *
 * <p>Prefers the consolidated {@link ConnectorIndexCapabilities} interface when
 * available, falling back to individual {@link ConnectorMetadata} methods
 * for backward compatibility with connectors that have not yet migrated.</p>
 *
 * <p>Instances are NOT cached — connector storage configuration may change
 * at runtime, so each resolution fetches fresh from the connector.</p>
 */
public final class ConnectorAccessorResolver implements CatalogIndexEvaluation {

    private final CatalogRegistry catalogRegistry;
    private final ConnectorSession session;
    private final Optional<ScalarObjectStorage> objects;

    public ConnectorAccessorResolver(CatalogRegistry catalogRegistry) {
        this(catalogRegistry, Optional.empty());
    }

    public ConnectorAccessorResolver(CatalogRegistry catalogRegistry, Optional<ScalarObjectStorage> objects) {
        this(catalogRegistry, objects, null);
    }

    private ConnectorAccessorResolver(CatalogRegistry catalogRegistry, Optional<ScalarObjectStorage> objects,
            ConnectorSession session) {
        this.objects = java.util.Objects.requireNonNull(objects);
        this.catalogRegistry = catalogRegistry;
        this.session = session;
    }

    /**
     * Binds this process resource to an immutable, exactly resolved connector operation.
     *
     * @param authenticatedSession trusted connector session supplied by the query authority
     * @return a resolver scoped to the supplied tenant, principal and catalog/schema
     * @throws org.pangrova.security.api.exception.AccessDeniedException if the scope is incomplete
     */
    public ConnectorAccessorResolver forSession(ConnectorSession authenticatedSession) {
        if (authenticatedSession == null || authenticatedSession.getUser() == null
                || authenticatedSession.getUser().isBlank()
                || authenticatedSession.getProperties().getOrDefault("tenant_id", "").isBlank()
                || authenticatedSession.getCatalog().isEmpty() || authenticatedSession.getSchema().isEmpty()) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Index connector access requires an authenticated tenant and resolved catalog/schema");
        }
        return new ConnectorAccessorResolver(catalogRegistry, objects, new ScopedSession(
                authenticatedSession.getUser(), authenticatedSession.getCatalog(), authenticatedSession.getSchema(),
                Map.copyOf(authenticatedSession.getProperties()), authenticatedSession.getQueryAuthority()));
    }

    /**
     * Resolves the file system accessor for the given catalog.
     *
     * @param catalogName catalog to resolve
     * @return the file system accessor
     * @throws IllegalArgumentException if catalog not registered or accessor not provided
     */
    public FileSystemAccessor resolve(String catalogName) {
        ConnectorMetadata metadata = getMetadata(catalogName);
        if (objects.isPresent()) {
            var tenant = session.getProperties().get("tenant_id");
            var descriptor = catalogRegistry.requireVisibleDescriptor(catalogName, tenant);
            if (!descriptor.equals(catalogRegistry.getCatalog(catalogName).getDescriptor())) {
                throw new IllegalStateException("Index storage deployment changed");
            }
            return objects.orElseThrow().resolve(descriptor, tenant, session.getSchema().orElseThrow());
        }
        Optional<ConnectorIndexCapabilities> support = metadata.getScopedIndexSupport(session);
        if (support.isPresent()) {
            return support.get().getFileSystemAccessor()
                    .orElseThrow(() -> new IllegalArgumentException(
                            "Catalog '" + catalogName + "' does not provide a FileSystemAccessor"));
        }
        return metadata.getFileSystemAccessor()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Catalog '" + catalogName + "' does not provide a FileSystemAccessor"));
    }

    /** Observes one exact current physical source under the caller's existing authorization scope. */
    public Optional<ConnectorReadSelection> selectCurrentRead(String catalogName, SchemaTableName table) {
        ConnectorMetadata metadata = getMetadata(catalogName, table.schema());
        var handle = metadata.getPhysicalTableHandle(session, table);
        if (handle == null) return Optional.empty();
        var selected = metadata.bindRead(session, handle);
        if ((selected.state() != ReadSnapshotState.SNAPSHOT && selected.state() != ReadSnapshotState.EMPTY)
                || selected.declaration().declarationEvidence()
                        != org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT
                || !table.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()) {
            return Optional.empty();
        }
        return Optional.of(selected);
    }

    /** Resolves the immutable data selection and verifies the persisted indexed-column declaration. */
    public ConnectorReadSelection selectScalarSource(IndexDescriptor descriptor) {
        var selected = selectScalarRead(descriptor);
        var exactSchema = selected.schemaIdentity().orElseThrow();
        if (!IndexSchemaFingerprint.of(descriptor.columnNames(), exactSchema.fields())
                .equals(descriptor.sourceSchemaFingerprint())) {
            throw new IllegalStateException("Scalar index selected schema differs from its persisted declaration");
        }
        for (String name : descriptor.columnNames()) {
            var column = IndexSchemaFingerprint.resolveExactColumn(name, exactSchema.fields());
            if (!IndexTypeCompatibility.isCompatible(descriptor.indexType(), column.type().name())) {
                throw new ScalarIndexValueContractException("Unqualified scalar index value contract for column "
                        + name + ": " + column.type() + "/" + descriptor.indexType());
            }
        }
        return selected;
    }

    /** Selects exact historical identity even when it no longer matches the indexed declaration. */
    public ConnectorReadSelection selectScalarRead(IndexDescriptor descriptor) {
        ConnectorMetadata metadata = getMetadata(descriptor.catalogName(), descriptor.schemaName());
        var table = new SchemaTableName(descriptor.schemaName(), descriptor.tableName());
        var current = metadata.getPhysicalTableHandle(session, table);
        if (current == null) {
            throw new IllegalStateException("Scalar index source table is unavailable: " + table);
        }
        ConnectorReadSelection selected = metadata.bindRead(session, current);
        String snapshot = descriptor.buildSnapshotId();
        if (!matchesSnapshot(selected, snapshot) && snapshot != null && !snapshot.isBlank()) {
            var historical = current.withTimeTravelSnapshot(snapshot);
            if (historical == current) {
                throw new IllegalStateException("Connector cannot select the scalar index snapshot: " + snapshot);
            }
            selected = metadata.bindRead(session, historical);
        }
        if (!matchesSnapshot(selected, snapshot) || !table.equals(selected.declaration().metadata().table())
                || selected.handle().incrementalRange().isPresent()) {
            throw new IllegalStateException("Scalar index source selection differs from the reserved snapshot");
        }
        if (selected.schemaIdentity().isEmpty()) {
            throw new IllegalStateException("Scalar index source has no exact selected schema declaration");
        }
        return selected;
    }

    /** Complete inventory from the actual selected source, never from a fresh latest snapshot. */
    public List<DataFileInfo> selectedScalarFiles(String catalogName, ConnectorReadSelection source) {
        return findSelectedScalarFiles(catalogName, source).orElseThrow(() -> new IllegalStateException(
                "Catalog '" + catalogName + "' does not prove a complete selected scalar inventory"));
    }

    /** Unsupported inventory is distinct from a proven empty selected inventory. */
    public Optional<List<DataFileInfo>> findSelectedScalarFiles(String catalogName, ConnectorReadSelection source) {
        ConnectorMetadata metadata = getMetadata(catalogName, source.declaration().metadata().table().schema());
        var support = metadata.getScopedIndexSupport(session);
        return support.flatMap(index -> index.selectedScalarFiles(source)).map(files -> {
            if (files.stream().map(SnapshotDataFile::path).distinct().count() != files.size()) {
                throw new IllegalStateException("Duplicate file in selected scalar inventory");
            }
            return files.stream().map(file -> new DataFileInfo(
                    file.path(), file.rowCount(), file.sizeBytes(), file.format())).toList();
        });
    }

    /** Revalidates the physical owner captured with this exact selected read. */
    public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(
            String catalogName, ConnectorReadSelection source) {
        if (source.physicalOwner().isEmpty()) return Optional.empty();
        ConnectorMetadata metadata = getMetadata(catalogName, source.declaration().metadata().table().schema());
        return metadata.getScopedIndexSupport(session).flatMap(support -> support.validateSelectedSourceOwner(source))
                .filter(source.physicalOwner().orElseThrow()::equals);
    }

    /** Pairwise connector value proof; absence of proof cannot admit reusable artifacts. */
    public boolean canReuseScalarMappingValues(String catalogName, ConnectorReadSelection prior,
            ConnectorReadSelection target, List<DataFileInfo> retainedFiles) {
        ConnectorMetadata metadata = getMetadata(catalogName, target.declaration().metadata().table().schema());
        var retained = retainedFiles.stream().map(file -> new SnapshotDataFile(
                file.filePath(), file.rowCount(), file.sizeBytes(), file.format())).toList();
        return metadata.getScopedIndexSupport(session)
                .map(support -> support.canReuseScalarMappingValues(prior, target, retained)).orElse(false);
    }

    /** Ordinary reuse verifies visibility metadata from both complete inventories. */
    public boolean canReuseScalarMappingValues(String catalogName, ConnectorReadSelection prior,
            ConnectorReadSelection target, List<DataFileInfo> priorFiles, List<DataFileInfo> targetFiles,
            List<DataFileInfo> retainedFiles) {
        ConnectorMetadata metadata = getMetadata(catalogName, target.declaration().metadata().table().schema());
        return metadata.getScopedIndexSupport(session)
                .map(support -> support.canReuseScalarMappingValues(prior, target,
                        snapshotFiles(priorFiles), snapshotFiles(targetFiles), snapshotFiles(retainedFiles)))
                .orElse(false);
    }

    /** Unknown row visibility semantics do not enter destructive delta planning. */
    public boolean hasVisibilityIndependentScalarValues(String catalogName, ConnectorReadSelection source) {
        ConnectorMetadata metadata = getMetadata(catalogName, source.declaration().metadata().table().schema());
        return metadata.getScopedIndexSupport(session)
                .map(support -> support.hasVisibilityIndependentScalarValues(source)).orElse(false);
    }

    /** Destructive-commit reuse requires its stronger connector-specific visibility proof. */
    public boolean canReuseScalarMappingValuesAfterDelete(String catalogName, ConnectorReadSelection prior,
            ConnectorReadSelection target, List<DataFileInfo> priorFiles, List<DataFileInfo> targetFiles,
            List<DataFileInfo> retainedFiles) {
        ConnectorMetadata metadata = getMetadata(catalogName, target.declaration().metadata().table().schema());
        return metadata.getScopedIndexSupport(session)
                .map(support -> support.canReuseScalarMappingValuesAfterDelete(prior, target,
                        snapshotFiles(priorFiles), snapshotFiles(targetFiles), snapshotFiles(retainedFiles)))
                .orElse(false);
    }

    private static List<SnapshotDataFile> snapshotFiles(List<DataFileInfo> files) {
        return files.stream().map(file -> new SnapshotDataFile(
                file.filePath(), file.rowCount(), file.sizeBytes(), file.format())).toList();
    }

    /** Resolves the selected source reader without a catalog-wide compatibility fallback. */
    public ColumnValueReader resolveColumnValueReader(String catalogName, ConnectorReadSelection source,
                                                       List<DataFileInfo> files) {
        ConnectorMetadata metadata = getMetadata(catalogName, source.declaration().metadata().table().schema());
        List<SnapshotDataFile> requested = files.stream().map(file -> new SnapshotDataFile(
                file.filePath(), file.rowCount(), file.sizeBytes(), file.format())).toList();
        return metadata.getScopedIndexSupport(session)
                .flatMap(support -> support.getColumnValueReader(source, requested))
                .orElseThrow(() -> new IllegalStateException(
                        "Catalog '" + catalogName + "' does not provide a snapshot-scoped ColumnValueReader"));
    }

    private static boolean matchesSnapshot(ConnectorReadSelection selection, String snapshot) {
        if (snapshot == null || snapshot.isBlank()) {
            return selection.state() == ReadSnapshotState.EMPTY;
        }
        return selection.state() == ReadSnapshotState.SNAPSHOT && selection.snapshotId().isPresent()
                && snapshot.equals(Long.toString(selection.snapshotId().orElseThrow()));
    }

    /**
     * Resolves the native index evaluator for the given catalog, or null if not supported.
     *
     * @param catalogName catalog to resolve
     * @return the native index evaluator, or null
     */
    @Override
    public NativeIndexEvaluator resolveNativeIndexEvaluator(String catalogName) {
        ConnectorMetadata metadata = getMetadata(catalogName);
        Optional<ConnectorIndexCapabilities> support = metadata.getScopedIndexSupport(session);
        if (support.isPresent()) {
            return support.get().getNativeIndexEvaluator().orElse(null);
        }
        return metadata.getNativeIndexEvaluator().orElse(null);
    }

    /**
     * Resolves native index capabilities declared by the given catalog.
     *
     * @param catalogName catalog to resolve
     * @return list of native capabilities (empty if none)
     */
    @Override
    public List<NativeIndexCapability> resolveNativeCapabilities(String catalogName) {
        ConnectorMetadata metadata = getMetadata(catalogName);
        Optional<ConnectorIndexCapabilities> support = metadata.getScopedIndexSupport(session);
        if (support.isPresent()) {
            return support.get().nativeIndexCapabilities();
        }
        return metadata.nativeIndexCapabilities();
    }

    /**
     * Lists current data files for the given table via the connector.
     *
     * @param catalogName catalog name
     * @param schemaName  schema name
     * @param tableName   table name
     * @return list of data file paths; empty if connector does not support listing
     */
    public List<String> listDataFiles(String catalogName, String schemaName, String tableName) {
        ConnectorMetadata metadata = getMetadata(catalogName, schemaName);
        Optional<ConnectorIndexCapabilities> support = metadata.getScopedIndexSupport(session);
        if (support.isPresent()) {
            return support.get().listDataFiles(catalogName, schemaName, tableName);
        }
        return metadata.listDataFiles(catalogName, schemaName, tableName);
    }

    /** Resolves current metadata and identity under the exact authorized connector scope. */
    public org.pangrova.indexing.evolution.IndexSchemaEvolutionHandler.SchemaObservation resolveTableObservation(
            String catalogName, String schemaName, String tableName) {
        var metadata = getMetadata(catalogName, schemaName);
        var name = new org.pangrova.connector.api.metadata.table.SchemaTableName(schemaName, tableName);
        try {
            var handle = metadata.getTableHandle(session, name);
            if (handle == null) {
                return org.pangrova.indexing.evolution.IndexSchemaEvolutionHandler.SchemaObservation.absent();
            }
            return new org.pangrova.indexing.evolution.IndexSchemaEvolutionHandler.SchemaObservation(
                    Optional.ofNullable(metadata.getTableMetadata(session, handle)),
                    metadata.getTableIdentity(session, handle));
        } catch (org.pangrova.connector.api.exception.ConnectorException missing) {
            if (missing.getErrorCode() == org.pangrova.common.enums.PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND) {
                return org.pangrova.indexing.evolution.IndexSchemaEvolutionHandler.SchemaObservation.absent();
            }
            throw missing;
        }
    }

    /**
     * Resolves snapshot-aware metadata for the given catalog and table, or null if not supported.
     *
     * @param catalogName catalog to resolve
     * @param schemaName  schema name
     * @param tableName   table name
     * @return the snapshot-aware metadata, or null
     */
    public org.pangrova.connector.api.index.SnapshotAwareMetadata resolveSnapshotAwareMetadata(
            String catalogName, String schemaName, String tableName) {
        ConnectorMetadata metadata = getMetadata(catalogName, schemaName);
        Optional<ConnectorIndexCapabilities> support = metadata.getScopedIndexSupport(session);
        if (support.isPresent()) {
            return support.get().getSnapshotAwareMetadata(schemaName, tableName).orElse(null);
        }
        return metadata.getSnapshotAwareMetadata(schemaName, tableName).orElse(null);
    }

    /**
     * Resolves file-level column statistics from the connector for the given data files.
     *
     * @param catalogName catalog name
     * @param schemaName  schema name
     * @param tableName   table name
     * @param dataFilePaths data file paths to collect statistics for
     * @return per-file statistics; empty list if connector does not support statistics
     */
    public List<org.pangrova.connector.api.index.statistics.DataFileStatistics> resolveFileStatistics(
            String catalogName, String schemaName, String tableName,
            List<String> dataFilePaths) {
        ConnectorMetadata metadata = getMetadata(catalogName, schemaName);
        return metadata.getFileStatistics(catalogName, schemaName, tableName, dataFilePaths);
    }

    /**
     * Resolves snapshot pinning only within the authorized catalog.
     * Returns null if the authorized catalog does not provide snapshot pinning.
     *
     * @return the snapshot pin provider, or null
     */
    public org.pangrova.connector.api.metadata.SnapshotPinProvider resolveSnapshotPinProvider() {
        requireScope();
        return getMetadata(session.getCatalog().orElseThrow()).getScopedIndexSupport(session)
                .flatMap(ConnectorIndexCapabilities::getSnapshotPinProvider).orElse(null);
    }

    /**
     * Resolves real DataFileInfo with row counts and sizes from connector metadata.
     * Replaces the pattern of creating DataFileInfo with zeros for unknown row counts.
     *
     * @param catalogName   catalog name
     * @param schemaName    schema name
     * @param tableName     table name
     * @param dataFilePaths data file paths to resolve
     * @return list of DataFileInfo with real row counts where available
     */
    public java.util.List<org.pangrova.indexing.build.DataFileInfo> resolveDataFileInfos(
            String catalogName, String schemaName, String tableName,
            List<String> dataFilePaths) {
        java.util.List<org.pangrova.connector.api.index.statistics.DataFileStatistics> stats =
                resolveFileStatistics(catalogName, schemaName, tableName, dataFilePaths);
        java.util.Map<String, org.pangrova.connector.api.index.statistics.DataFileStatistics> statsMap =
                new java.util.HashMap<>();
        for (org.pangrova.connector.api.index.statistics.DataFileStatistics s : stats) {
            statsMap.put(s.dataFilePath(), s);
        }
        java.util.List<org.pangrova.indexing.build.DataFileInfo> result = new java.util.ArrayList<>();
        for (String path : dataFilePaths) {
            org.pangrova.connector.api.index.statistics.DataFileStatistics s = statsMap.get(path);
            if (s != null) {
                result.add(new org.pangrova.indexing.build.DataFileInfo(
                        path, s.rowCount(), s.fileSizeBytes(), detectFormat(path)));
            } else {
                result.add(new org.pangrova.indexing.build.DataFileInfo(path, 0, 0, detectFormat(path)));
            }
        }
        return result;
    }

    /**
     * Combines {@link #listDataFiles} and {@link #resolveDataFileInfos}.
     * Lists all current data files for a table, then resolves their metadata.
     */
    public java.util.List<org.pangrova.indexing.build.DataFileInfo> listDataFilesDetailed(
            String catalogName, String schemaName, String tableName) {
        List<String> files = listDataFiles(catalogName, schemaName, tableName);
        if (files.isEmpty()) {
            return java.util.List.of();
        }
        return resolveDataFileInfos(catalogName, schemaName, tableName, files);
    }

    /** Detects file format from path extension. */
    private static String detectFormat(String path) {
        if (path == null) return "unknown";
        String lower = path.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".parquet")) return "parquet";
        if (lower.endsWith(".orc")) return "orc";
        if (lower.endsWith(".avro")) return "avro";
        return "unknown";
    }

    private ConnectorMetadata getMetadata(String catalogName) {
        requireScope();
        if (!session.getCatalog().orElseThrow().equals(catalogName)) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Index connector scope does not match the requested catalog");
        }
        CatalogHandle handle = catalogRegistry.getCatalog(catalogName);
        if (handle == null) {
            throw new IllegalArgumentException(
                    "Catalog '" + catalogName + "' is not registered");
        }
        return handle.getMetadata(session);
    }

    private ConnectorMetadata getMetadata(String catalogName, String schemaName) {
        requireScope();
        if (!session.getSchema().orElseThrow().equals(schemaName)) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Index connector scope does not match the requested schema");
        }
        return getMetadata(catalogName);
    }

    private void requireScope() {
        if (session == null) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Index connector access requires a trusted authorization scope; "
                            + "background maintenance must reauthorize before metadata lookup");
        }
    }

    private record ScopedSession(String user, Optional<String> catalog, Optional<String> schema,
                                 Map<String, String> properties,
                                 Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> queryAuthority)
            implements ConnectorSession {
        @Override public String getUser() { return user; }
        @Override public Optional<String> getCatalog() { return catalog; }
        @Override public Optional<String> getSchema() { return schema; }
        @Override public Map<String, String> getProperties() { return properties; }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return queryAuthority;
        }
    }
}
