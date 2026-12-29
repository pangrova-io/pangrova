package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.indexing.build.BuildMappingPersister;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.indexing.IndexGenerationPublisher;
import org.pangrova.coordinator.indexing.ScalarSelectedSource;
import org.pangrova.indexing.api.exception.IndexAlreadyExistsException;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.parser.api.ast.statement.DropIndexStatement;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.descriptor.IndexDescriptorTransitions;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Executes index DDL statements: CREATE/DROP/SHOW/ALTER INDEX.
 * Delegates non-AI data-skipping indexes to the JVM build plane and AI index
 * artifacts to the durable Native work plane.
 */
public final class IndexDdlExecutor implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(IndexDdlExecutor.class);
    /** Stable column order for SHOW INDEXES, including results with no descriptors. */
    public static final List<String> SHOW_INDEX_COLUMNS = List.of(
            "index_name", "index_type", "columns", "state", "stale_reason", "created_at", "algorithm", "metric",
            "index_id", "generation", "build_snapshot_id", "last_indexed_snapshot_id", "updated_at");
    /** Opt-in status columns; the original descriptor-only result never changes. */
    public static final List<String> SHOW_INDEX_STATUS_COLUMNS = java.util.stream.Stream.concat(
            SHOW_INDEX_COLUMNS.stream(), List.of("current_snapshot_id", "publication_generation",
                    "publication_snapshot_id", "published_at", "freshness_status", "coverage_status",
                    "published_source_objects", "current_files", "covered_files", "coverage_ratio").stream())
            .toList();
    private static final java.time.Duration CALLBACK_SHUTDOWN_TIMEOUT = java.time.Duration.ofSeconds(30);
    private static final int CALLBACK_QUEUE_CAPACITY = 256;

    private final IndexDdlContext deps;
    private final Set<CompletableFuture<Void>> inFlightCompletions = ConcurrentHashMap.newKeySet();
    private final AccessControl accessControl;
    private final ExecutorService callbackExecutor;

    /** Creates an index DDL executor with durable metadata and callback dependencies. */
    public IndexDdlExecutor(IndexDdlContext deps, AccessControl accessControl) {
        this.deps = deps;
        this.accessControl = accessControl;
        this.callbackExecutor = org.pangrova.common.concurrency.ManagedExecutorFactory
                .newBoundedThreadPool("index-build-callback", 4, CALLBACK_QUEUE_CAPACITY);
    }

    @Override
    public void close() {
        drainInFlightCompletions();
        ResourceCloser.shutdownExecutor(callbackExecutor, CALLBACK_SHUTDOWN_TIMEOUT);
    }

    /**
     * Waits for every registered build completion to finish so closing this executor cannot
     * abandon an admitted build with its descriptor still BUILDING.
     */
    private void drainInFlightCompletions() {
        long deadline = System.nanoTime() + CALLBACK_SHUTDOWN_TIMEOUT.toNanos();
        while (true) {
            List<CompletableFuture<Void>> pending = List.copyOf(inFlightCompletions);
            if (pending.isEmpty()) {
                return;
            }
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                LOG.warn("event=build_completion_drain_timeout pending={}", pending.size());
                return;
            }
            try {
                CompletableFuture.allOf(pending.toArray(new CompletableFuture[0]))
                        .get(remainingNanos, TimeUnit.NANOSECONDS);
            } catch (TimeoutException timeout) {
                LOG.warn("event=build_completion_drain_timeout pending={}", pending.size());
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                LOG.warn("event=build_completion_drain_interrupted pending={}", pending.size());
                return;
            } catch (ExecutionException failed) {
                LOG.warn("event=build_completion_drain_failed error={}", failed.getMessage());
            }
        }
    }

    /**
     * Checks access control for index DDL operations.
     * CREATE/DROP/ALTER INDEX → ALTER permission on the target table.
     * SHOW INDEXES → SELECT permission on the target table.
     *
     * @param tableRef the target table
     * @param user     the user identity; null skips the check
     * @param requireAlter true for CREATE/DROP/ALTER, false for SHOW (SELECT)
     */
    private void checkAccess(QualifiedTableName tableRef, UserIdentity user, boolean requireAlter) {
        if (accessControl == null) {
            return;
        }
        if (user == null) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Anonymous access denied for index DDL on " + tableRef);
        }
        if (requireAlter) {
            accessControl.checkCanAlterTable(
                    user, tableRef.catalog(), tableRef.schema(), tableRef.table());
        } else {
            accessControl.checkCanSelectFromTable(
                    user, tableRef.catalog(), tableRef.schema(), tableRef.table());
        }
    }

    /** Index builders read physical source columns without query-time row filters or masks. */
    private void checkRawBuildRead(QualifiedTableName tableRef, UserIdentity user, List<String> columns) {
        if (accessControl == null) {
            return;
        }
        if (user == null) {
            throw new AccessDeniedException("Anonymous source read denied for index build on " + tableRef);
        }
        accessControl.checkCanSelectFromColumns(
                user, tableRef.catalog(), tableRef.schema(), tableRef.table(), Set.copyOf(columns));
        if (accessControl.getRowFilter(user, tableRef.catalog(), tableRef.schema(), tableRef.table()).isPresent()) {
            throw new AccessDeniedException("Index build cannot bypass a source row filter on " + tableRef);
        }
        if (columns.isEmpty()) return;
        var masks = accessControl.getColumnMasks(user, tableRef.catalog(), tableRef.schema(), tableRef.table());
        if (columns.stream().anyMatch(column -> masks.mask(column).isPresent())) {
            throw new AccessDeniedException("Index build cannot bypass a source column mask on " + tableRef);
        }
    }

    /** Validates and submits a CREATE INDEX request. */
    public List<TypedRow> executeCreateIndex(
            CreateIndexStatement stmt, QuerySession context) {
        String tenantId = context.tenantId();
        UserIdentity user = context.userIdentity();
        requireTenantId(tenantId);
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        checkAccess(tableRef, user, true);
        var session = SessionContextConverter.toConnectorSession(context, tableRef.catalog(), tableRef.schema());
        var accessors = deps.accessorResolver().forSession(session);
        IndexType indexType = parseIndexType(stmt.indexType());
        var source = stmt.properties().containsKey("storage") && indexType == IndexType.BTREE
                ? IndexDdlValidation.resolveScalarTable(tableRef, deps.catalogRegistry(), session,
                        formatSnapshot(stmt, indexType, stmt.columnNames()))
                : IndexDdlValidation.resolveTable(tableRef, deps.catalogRegistry(), session);
        List<String> columns = IndexDdlValidation.validateColumns(
                tableRef, stmt.columnNames(), indexType, source.table());
        checkRawBuildRead(tableRef, user, columns);
        IndexDdlValidation.validateMultiColumnConstraints(indexType, columns);
        if (stmt.properties().containsKey("storage")) {
            long snapshot = formatSnapshot(stmt, indexType, columns);
            source.deployment().verifyCurrent();
            var publication = new OfficialIndexPublicationExecutor(deps.catalogRegistry(), accessControl)
                    .publishFormat(context, tableRef, snapshot, columns.get(0), stmt.indexName(), indexType);
            return formatResult(stmt.indexName(), snapshot, publication.reference().version());
        }
        IndexDdlValidation.checkNativeCapabilityOverlap(
                tableRef.catalog(), columns, indexType, stmt.force(), accessors);

        boolean nativeArtifact = requiresNativeArtifact(indexType);
        IndexBuildInput buildInput = resolveBuildInput(tableRef, !nativeArtifact, context);
        source.deployment().verifyCurrent();
        String schemaFingerprint = org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                columns, source.table().typedColumns());
        IndexDescriptor descriptor = buildDescriptor(
                stmt.indexName(), tableRef, columns, indexType,
                IndexBuildProperties.canonicalize(indexType, stmt.properties()),
                buildInput.sourceSnapshot(), tenantId, schemaFingerprint);
        requireNativeBuildSupport(descriptor);
        if (!nativeArtifact
                && findActiveIndex(stmt.indexName(), tableRef, tenantId) == null
                && !deps.buildServices().dataSkipping().canAdmitBuild(tenantId)) {
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index build admission is at capacity for '" + stmt.indexName() + "'");
        }

        String nativeAttempt = nativeArtifact ? UUID.randomUUID().toString() : null;
        List<TypedRow> earlyResult = registerIndexOrSkip(descriptor, stmt, user, tableRef, tenantId, nativeAttempt);
        if (earlyResult != null) {
            return earlyResult;
        }
        submitAsyncBuild(descriptor, tableRef, buildInput.dataFiles(), context, nativeAttempt);
        LOG.info("action=create_index indexId={} index={} table={} type={}",
                descriptor.indexId(), stmt.indexName(), tableRef, indexType);
        return buildCreateResult(descriptor.indexId(), IndexState.BUILDING);
    }

    static long formatSnapshot(CreateIndexStatement statement, IndexType type, List<String> columns) {
        if (!Set.of(IndexType.BTREE, IndexType.INVERTED, IndexType.VECTOR).contains(type)
                || columns.size() != 1 || statement.ifNotExists() || statement.force()) {
            throw new IllegalArgumentException("Expected a supported format index, one field and an exact snapshot");
        }
        return formatSnapshot(statement.properties());
    }

    private static List<TypedRow> formatResult(String index, long source, long published) {
        return List.of(TypedRow.builder().putString("index_name", index)
                .putString("state", "PUBLISHED").putRaw("source_snapshot", source)
                .putRaw("published_snapshot", published).build());
    }

    static long formatSnapshot(Map<String, String> options) {
        if (!"format".equals(options.get("storage")) || !options.keySet().equals(Set.of("storage", "snapshot"))
                || !options.get("snapshot").matches("[1-9][0-9]{0,18}")) {
            throw new IllegalArgumentException("Expected a supported format index, one field and an exact snapshot");
        }
        return Long.parseLong(options.get("snapshot"));
    }

    private List<TypedRow> registerIndexOrSkip(
            IndexDescriptor descriptor, CreateIndexStatement stmt, UserIdentity user,
            QualifiedTableName tableRef, String tenantId, String nativeAttempt) {
        try {
            if (user == null || user.principal() == null || user.principal().isBlank()) {
                throw new AccessDeniedException("Index build requires an authenticated subject");
            }
            if (requiresNativeArtifact(descriptor.indexType())) {
                deps.indexMetadataStore().registerNativeIndex(descriptor, nativeAttempt, user.principal());
            } else {
                deps.indexMetadataStore().registerIndexWithBuildAuthority(descriptor, user.principal());
            }
            return null;
        } catch (IndexAlreadyExistsException e) {
            if (stmt.ifNotExists()) {
                LOG.info("action=create_index_skip_exists index={} table={}",
                        stmt.indexName(), descriptor.tableName());
                IndexDescriptor existing = findActiveIndex(stmt.indexName(), tableRef, tenantId);
                if (existing == null) {
                    throw e;
                }
                return buildCreateResult(existing.indexId(), existing.state());
            }
            throw e;
        }
    }

    /** Drops the named index and schedules cleanup of its artifacts. */
    public List<TypedRow> executeDropIndex(
            DropIndexStatement stmt, QuerySession context) {
        String tenantId = context.tenantId();
        UserIdentity user = context.userIdentity();
        requireTenantId(tenantId);
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        checkAccess(tableRef, user, true);
        IndexDescriptor target = findActiveIndex(stmt.indexName(), tableRef, tenantId);

        if (target == null && stmt.ifExists()) {
            return List.of();
        }
        if (target == null) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_NOT_FOUND,
                    "Index '" + stmt.indexName() + "' not found on table " + tableRef);
        }

        performDrop(target, tableRef, stmt.indexName(), tenantId);
        return List.of();
    }

    private IndexDescriptor findActiveIndex(
            String indexName, QualifiedTableName tableRef, String tenantId) {
        return deps.indexMetadataStore()
                .findIndexesByTable(
                        tenantId, tableRef.catalog(), tableRef.schema(), tableRef.table())
                .stream()
                .filter(d -> d.indexName().equals(indexName))
                .filter(d -> d.state() != IndexState.DROPPED)
                .findFirst()
                .orElse(null);
    }

    private void performDrop(
            IndexDescriptor target, QualifiedTableName tableRef,
            String indexName, String tenantId) {
        // Drop ALL generations of this index (not just the first found)
        List<IndexDescriptor> allGenerations = deps.indexMetadataStore()
                .findIndexesByTable(
                        tenantId, tableRef.catalog(), tableRef.schema(), tableRef.table())
                .stream()
                .filter(d -> d.indexName().equals(indexName))
                .filter(d -> d.state() != IndexState.DROPPED)
                .toList();

        for (IndexDescriptor descriptor : allGenerations) {
            deps.indexMetadataStore().withIndexLifecycleLock(descriptor.indexId(), () -> {
                deps.buildServices().dataSkipping().cancelBuild(descriptor.indexId());
                if (deps.buildServices().aiNative() != null) {
                    deps.buildServices().aiNative().cancel(
                            descriptor.indexId(), tenantId, Instant.now());
                }
                deps.indexMetadataStore().dropIndex(descriptor.indexId(), Instant.now());
            });
        }
        emitCacheEvent("DROP", target.indexId(), tableRef);
        LOG.info("action=drop_index indexId={} index={} table={} generationsDropped={}",
                target.indexId(), indexName, tableRef, allGenerations.size());
    }

    private void emitCacheEvent(String eventType, String indexId, QualifiedTableName tableRef) {
        try {
            deps.indexMetadataStore().insertCacheEvent(eventType, indexId,
                    tableRef.catalog(), tableRef.schema(), tableRef.table(), Instant.now());
        } catch (Exception e) {
            LOG.warn("action=cache_event_insert_failed eventType={} indexId={} error={}",
                    eventType, indexId, e.getMessage());
        }
    }

    /** Returns visible index descriptors for the requested table. */
    public List<TypedRow> executeShowIndexes(
            ShowIndexesStatement stmt, QuerySession context) {
        String tenantId = context.tenantId();
        UserIdentity user = context.userIdentity();
        requireTenantId(tenantId);
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        boolean statusAuthorized = false;
        if (stmt.withStatus()) {
            statusAuthorized = authorizeUnfilteredStatus(tableRef, user);
        } else {
            checkAccess(tableRef, user, false);
        }
        var indexes = deps.indexMetadataStore()
                .findIndexesByTable(tenantId, tableRef.catalog(), tableRef.schema(), tableRef.table()).stream()
                .filter(d -> d.state() != IndexState.DROPPED)
                .sorted(java.util.Comparator.comparing(IndexDescriptor::indexName)
                        .thenComparing(IndexDescriptor::indexId))
                .toList();
        if (!stmt.withStatus()) {
            return indexes.stream().map(IndexDdlExecutor::descriptorToRow).toList();
        }
        if (!statusAuthorized) {
            return indexes.stream().map(d -> IndexStatusReader.Status.restricted().appendTo(descriptorRow(d))).toList();
        }
        var accessors = deps.accessorResolver().forSession(
                SessionContextConverter.toConnectorSession(context, tableRef.catalog(), tableRef.schema()));
        var nativeSource = Optional.ofNullable(deps.buildServices().aiNative())
                .map(DurableIndexBuildService::publicationSource);
        var statuses = new IndexStatusReader(deps.indexMetadataStore(), accessors, nativeSource)
                .read(tableRef, indexes);
        return java.util.stream.IntStream.range(0, indexes.size())
                .mapToObj(i -> statuses.get(i).appendTo(descriptorRow(indexes.get(i)))).toList();
    }

    private boolean authorizeUnfilteredStatus(QualifiedTableName table, UserIdentity user) {
        if (accessControl == null) return false;
        if (user == null) {
            throw new AccessDeniedException("Anonymous access denied for index status on " + table);
        }
        var authorization = accessControl.beginReadAuthorization(user);
        authorization.requireSelect(table.catalog(), table.schema(), table.table());
        try {
            // Same subject/policy snapshot as SELECT; physical counts cannot
            // bypass base row filters, masks or restricted column grants.
            authorization.requireUnfilteredMetadata(table.catalog(), table.schema(), table.table());
            return true;
        } catch (AccessDeniedException restricted) {
            return false;
        }
    }

    /** Submits a rebuild for an existing index. */
    public List<TypedRow> executeAlterIndex(
            AlterIndexStatement stmt, QuerySession context) {
        String tenantId = context.tenantId();
        UserIdentity user = context.userIdentity();
        requireTenantId(tenantId);
        QualifiedTableName tableRef = SessionTableNames.resolveTableRef(stmt.tableName().parts(), context);
        checkAccess(tableRef, user, true);
        if (!stmt.properties().isEmpty()) {
            long snapshot = formatSnapshot(stmt.properties());
            var publication = new OfficialIndexPublicationExecutor(deps.catalogRegistry(), accessControl)
                    .rebuildFormat(context, tableRef, snapshot, stmt.indexName());
            return formatResult(stmt.indexName(), snapshot, publication.reference().version());
        }
        IndexDescriptor target = findRebuildableIndex(
                tableRef, stmt.indexName(), tenantId);
        var session = SessionContextConverter.toConnectorSession(context, tableRef.catalog(), tableRef.schema());
        var source = IndexDdlValidation.resolveTable(tableRef, deps.catalogRegistry(), session);
        List<String> columns = IndexDdlValidation.validateExistingColumns(
                tableRef, target.columnNames(), target.indexType(), source.table());
        String schemaFingerprint = org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                columns, source.table().typedColumns());
        if (target.state() != IndexState.STALE && target.sourceSchemaFingerprint() != null
                && !schemaFingerprint.equals(target.sourceSchemaFingerprint())) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index source schema changed; wait for fenced schema reconciliation before rebuild");
        }
        checkRawBuildRead(tableRef, user, columns);

        boolean nativeArtifact = requiresNativeArtifact(target.indexType());
        IndexBuildInput buildInput = resolveBuildInput(tableRef, !nativeArtifact, context);
        source.deployment().verifyCurrent();
        requireNativeBuildSupport(target);
        BuildAdmission admission = prepareRebuild(target, buildInput.sourceSnapshot(), schemaFingerprint);
        IndexDescriptor rebuilt = admission.descriptor();
        submitAsyncBuild(rebuilt, tableRef, buildInput.dataFiles(), context, admission.nativeAttempt());
        emitRebuildCacheEvent(target, tableRef);
        LOG.info("action=alter_index_rebuild indexId={} index={} generation={}",
                target.indexId(), stmt.indexName(), rebuilt.generation());
        return buildCreateResult(target.indexId(), IndexState.BUILDING);
    }

    private IndexDescriptor findRebuildableIndex(
            QualifiedTableName tableRef, String indexName, String tenantId) {
        List<IndexDescriptor> indexes = deps.indexMetadataStore()
                .findIndexesByTable(
                        tenantId, tableRef.catalog(), tableRef.schema(), tableRef.table());
        IndexDescriptor target = indexes.stream()
                .filter(d -> d.indexName().equals(indexName))
                .filter(d -> d.state() != IndexState.DROPPED)
                .findFirst()
                .orElseThrow(() -> new PangrovaException(PangrovaErrorCode.METADATA_INDEX_NOT_FOUND,
                        "Index '" + indexName + "' not found on table " + tableRef));
        return target;
    }

    private BuildAdmission prepareRebuild(
            IndexDescriptor target, String sourceSnapshot, String sourceSchemaFingerprint) {
        // Retry with fresh read on optimistic lock failure. CREATE INDEX completes
        // asynchronously and may update updatedAt between findRebuildableIndex()
        // and the CAS below — a benign race that we resolve by re-reading.
        IndexDescriptor current = target;
        String tenantId = target.tenantId();
        for (int attempt = 0; attempt < 3; attempt++) {
            // Capture the exact PostgreSQL timestamp fence before handing the build to another thread.
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            int newGeneration = current.generation() + 1;
            IndexDescriptor rebuilt = IndexDescriptorTransitions.transition(current
                    .withSourceSchemaFingerprint(sourceSchemaFingerprint)
                    .withGeneration(newGeneration, now)
                    .withBuildSnapshotId(sourceSnapshot, now), IndexState.BUILDING, now);
            String nativeAttempt = requiresNativeArtifact(current.indexType()) ? UUID.randomUUID().toString() : null;
            boolean updated = nativeAttempt == null ? deps.indexMetadataStore().beginIndexGeneration(
                    current.indexId(), newGeneration, sourceSnapshot,
                    now, current.updatedAt(), current.state(), current.generation(), sourceSchemaFingerprint)
                    : deps.indexMetadataStore().beginNativeIndexGeneration(current.indexId(), newGeneration,
                            sourceSnapshot, now, current.updatedAt(), current.state(), current.generation(),
                            sourceSchemaFingerprint, nativeAttempt);
            if (updated) {
                return new BuildAdmission(rebuilt, nativeAttempt);
            }
            LOG.debug("action=rebuild_retry attempt={} indexId={}", attempt + 1, current.indexId());
            // Re-read fresh descriptor for next attempt
            String indexId = current.indexId();
            String indexName = current.indexName();
            List<IndexDescriptor> indexes = deps.indexMetadataStore()
                    .findIndexesByTable(
                            tenantId, current.catalogName(), current.schemaName(), current.tableName());
            current = indexes.stream()
                    .filter(d -> d.indexId().equals(indexId))
                    .filter(d -> d.state() != IndexState.DROPPED)
                    .findFirst()
                    .orElseThrow(() -> new PangrovaException(PangrovaErrorCode.METADATA_INDEX_NOT_FOUND,
                            "Index '" + indexName + "' was dropped during rebuild"));
            if (!current.columnNames().equals(target.columnNames()) || current.indexType() != target.indexType()
                    || !java.util.Objects.equals(current.sourceSchemaFingerprint(), target.sourceSchemaFingerprint())) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                        "Index source binding changed during rebuild; retry with the current declaration");
            }
            if (current.state() != IndexState.STALE && current.sourceSchemaFingerprint() != null
                    && !sourceSchemaFingerprint.equals(current.sourceSchemaFingerprint())) {
                throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                        "Index source schema changed during rebuild");
            }
        }
        throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                "ALTER INDEX REBUILD failed: concurrent modification on index '"
                        + current.indexName() + "'");
    }

    private void emitRebuildCacheEvent(IndexDescriptor target, QualifiedTableName tableRef) {
        try {
            deps.indexMetadataStore().insertCacheEvent("REBUILD", target.indexId(),
                    tableRef.catalog(), tableRef.schema(), tableRef.table(), Instant.now());
        } catch (Exception e) {
            LOG.warn("action=cache_event_insert_failed eventType=REBUILD indexId={} error={}",
                    target.indexId(), e.getMessage());
        }
    }

    // --- Private helpers ---

    private void submitAsyncBuild(
            IndexDescriptor descriptor,
            QualifiedTableName tableRef,
            List<org.pangrova.indexing.build.DataFileInfo> dataFiles,
            QuerySession context, String nativeAttempt) {
        try {
            if (requiresNativeArtifact(descriptor.indexType())) {
                DurableIndexBuildService nativeBuild = deps.buildServices().aiNative();
                if (nativeBuild == null || !DurableIndexBuildService.supports(descriptor)) {
                    throw new IllegalStateException(
                            "AI Native index capability is unavailable for "
                                    + descriptor.indexType() + "/"
                                    + descriptor.properties().getOrDefault(
                                            "algorithm", "default"));
                }
                String jobId = nativeBuild.submit(descriptor, tableRef, context, nativeAttempt);
                LOG.info("event=native_index_build_queued indexId={} generation={} jobId={}",
                        descriptor.indexId(), descriptor.generation(), jobId);
                return;
            }
            var accessors = deps.accessorResolver().forSession(
                    SessionContextConverter.toConnectorSession(context, tableRef.catalog(), tableRef.schema()));
            var source = accessors.selectScalarSource(descriptor);
            var proof = ScalarSelectedSource.capture(descriptor, accessors, source);
            var selectedFiles = accessors.selectedScalarFiles(tableRef.catalog(), source);
            if (dataFiles.size() != selectedFiles.size()
                    || !new java.util.HashSet<>(dataFiles).equals(new java.util.HashSet<>(selectedFiles))) {
                throw new IllegalStateException("Build input differs from selected scalar inventory");
            }
            if (dataFiles.isEmpty()) {
                // An empty generation still depends on its source snapshot. Route it
                // through the same pin-and-publication barrier as a nonempty build.
                registerBuildCompletionHandler(descriptor, proof, dataFiles.size(),
                        deps.buildServices().dataSkipping().submitBuildTask(
                                descriptor, dataFiles, null, null, proof.physicalOwner(), null));
                return;
            }
            var fsAccessor = accessors.resolve(tableRef.catalog());
            var columnReader = accessors.resolveColumnValueReader(tableRef.catalog(), source, dataFiles);

            java.util.function.Consumer<List<org.pangrova.indexing.build.BuildFileMapping>> mappingConsumer =
                    batch -> BuildMappingPersister.persist(
                            deps.indexMetadataStore(), batch, descriptor.generation(),
                            descriptor.buildSnapshotId());

            CompletableFuture<org.pangrova.indexing.build.IndexBuildResult> future =
                    deps.buildServices().dataSkipping().submitBuildTask(
                            descriptor, dataFiles, fsAccessor, columnReader, proof.physicalOwner(), mappingConsumer);
            registerBuildCompletionHandler(descriptor, proof, dataFiles.size(), future);
        } catch (Exception e) {
            recordBuildFailure(descriptor, nativeAttempt, e);
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index build could not be submitted for '" + descriptor.indexName() + "'",
                    e);
        }
    }

    /**
     * Registers a completion handler that updates index state after build finishes.
     * Implements DROP-before-READY guard: if the index was dropped during build,
     * the state update is skipped. Uses optimistic locking to prevent concurrent
     * state corruption in multi-coordinator deployments.
     */
    private void registerBuildCompletionHandler(IndexDescriptor descriptor,
            ScalarSelectedSource source,
            int expectedFiles,
            CompletableFuture<org.pangrova.indexing.build.IndexBuildResult> future) {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        inFlightCompletions.add(completion);
        future.whenComplete((result, failure) -> {
            try {
                dispatchCompletion(() -> {
                    try {
                        handleBuildCompletion(descriptor, source, expectedFiles, result, failure);
                    } finally {
                        inFlightCompletions.remove(completion);
                        completion.complete(null);
                    }
                });
            } catch (RuntimeException dispatchFailure) {
                inFlightCompletions.remove(completion);
                completion.completeExceptionally(dispatchFailure);
                LOG.error("event=build_completion_dispatch_failed indexId={} error={}",
                        descriptor.indexId(), dispatchFailure.getMessage(), dispatchFailure);
            }
        });
    }

    private void dispatchCompletion(Runnable completion) {
        try {
            callbackExecutor.execute(completion);
        } catch (RejectedExecutionException rejected) {
            LOG.warn("event=build_completion_inline reason=callback_queue_full");
            completion.run();
        }
    }

    private void handleBuildCompletion(IndexDescriptor descriptor,
            ScalarSelectedSource source,
            int expectedFiles,
            org.pangrova.indexing.build.IndexBuildResult result,
            Throwable failure) {
        String indexId = descriptor.indexId();
        if (failure != null) {
            if (failure instanceof java.util.concurrent.CancellationException) {
                LOG.info("event=build_cancelled indexId={}", indexId);
            } else {
                LOG.warn("event=build_completion_handler_error indexId={} error={}",
                        indexId, failure.getMessage());
            }
            recordBuildFailure(descriptor, failure instanceof Exception exception
                    ? exception
                    : new IllegalStateException("Index build failed", failure));
            return;
        }
        try {
            processBuildResult(descriptor, source, expectedFiles, result);
        } catch (RuntimeException completionFailure) {
            LOG.warn("event=build_completion_processing_failed indexId={} error={}",
                    indexId, completionFailure.getMessage(), completionFailure);
            recordBuildFailure(descriptor, completionFailure);
        }
    }

    private void processBuildResult(IndexDescriptor building,
            ScalarSelectedSource source,
            int expectedFiles, org.pangrova.indexing.build.IndexBuildResult result) {
        String indexId = building.indexId();
        int expectedGeneration = building.generation();
        Optional<IndexDescriptor> current = deps.indexMetadataStore().findIndex(indexId);
        if (current.isEmpty() || current.get().state() == IndexState.DROPPED) {
            LOG.info("event=build_completed_index_dropped indexId={}", indexId);
            return;
        }
        boolean initialBuild = current.get().state() == IndexState.BUILDING
                && current.get().generation() == expectedGeneration;
        boolean onlineBuild = (current.get().state() == IndexState.READY
                || current.get().state() == IndexState.STALE)
                && current.get().generation() == expectedGeneration - 1;
        if (!initialBuild && !onlineBuild) {
            LOG.info("event=build_generation_mismatch indexId={} expected={} actual={}",
                    indexId, expectedGeneration, current.get().generation());
            return;
        }
        IndexState newState;
        if (result.isFullySuccessful() && result.successCount() == expectedFiles) {
            var accessors = IndexSourceAuthority.forDescriptor(
                    deps.indexMetadataStore(), deps.buildServices(), deps.accessorResolver(), building);
            IndexGenerationPublisher.publish(
                    deps.indexMetadataStore(), building, source, accessors, expectedFiles);
            newState = IndexState.READY;
        } else {
            newState = IndexState.STALE;
            recordBuildFailure(building, new IllegalStateException(
                    "Incomplete index build: " + result));
        }
        LOG.info("event=build_completed indexId={} generation={} success={} failed={} state={}",
                indexId, expectedGeneration, result.successCount(),
                result.failureCount(), newState);
    }

    @org.pangrova.common.VisibleForTesting
    void recordBuildFailure(IndexDescriptor building, Exception failure) {
        recordBuildFailure(building, null, failure);
    }

    @org.pangrova.common.VisibleForTesting
    void recordBuildFailure(IndexDescriptor building, String nativeAttempt, Exception failure) {
        try {
            String reason = failure.getMessage() == null
                    ? "build_error" : failure.getMessage();
            boolean failed;
            if (requiresNativeArtifact(building.indexType())) {
                if (nativeAttempt == null) {
                    throw new IllegalStateException("Native failure has no captured submission attempt");
                }
                failed = deps.indexMetadataStore().failNativeSubmissionAttempt(
                        building.indexId(), building.generation(), nativeAttempt, building.updatedAt(),
                        Instant.now(), reason);
            } else {
                failed = deps.indexMetadataStore().failIndexGeneration(
                        building.indexId(), building.generation(), building.updatedAt(), Instant.now(), reason);
            }
            if (!failed) {
                LOG.warn("event=build_failure_fence_lost indexId={} generation={}",
                        building.indexId(), building.generation());
            }
        } catch (Exception stateFailure) {
            LOG.warn("event=build_error_state_update_failed indexId={} error={}",
                    building.indexId(), stateFailure.getMessage(), stateFailure);
        }
    }

    private static IndexDescriptor buildDescriptor(
            String indexName, QualifiedTableName ref,
            List<String> columns, IndexType indexType,
            Map<String, String> properties, String sourceSnapshot,
            String tenantId, String schemaFingerprint) {
        // PostgreSQL persists timestamps at microsecond precision; retain the admission fence.
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var boundProperties = new java.util.LinkedHashMap<>(properties);
        boundProperties.put(IndexDescriptor.SOURCE_SCHEMA_FINGERPRINT_PROPERTY, schemaFingerprint);
        return new IndexDescriptor(
                UUID.randomUUID().toString(), indexName,
                ref.catalog(), ref.schema(), ref.table(),
                columns, indexType, boundProperties,
                IndexState.BUILDING, null, 0, sourceSnapshot, null, now, now, tenantId);
    }

    private static void requireTenantId(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            throw new PangrovaException(
                    PangrovaErrorCode.ACCESS_DENIED,
                    "Tenant identity is required for index DDL");
        }
    }

    static boolean requiresNativeArtifact(IndexType indexType) {
        return indexType.requiresNativeArtifact();
    }

    private void requireNativeBuildSupport(IndexDescriptor descriptor) {
        if (!requiresNativeArtifact(descriptor.indexType())) {
            return;
        }
        DurableIndexBuildService nativeBuild = deps.buildServices().aiNative();
        if (nativeBuild == null) {
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "AI Native index build service is not configured");
        }
        if (!DurableIndexBuildService.supports(descriptor)) {
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "AI Native index algorithm is not implemented: "
                            + descriptor.properties().getOrDefault(
                                    "algorithm", "default"));
        }
    }

    private IndexBuildInput resolveBuildInput(
            QualifiedTableName tableRef, boolean materializeDataFiles, QuerySession context) {
        SnapshotAwareMetadata metadata = deps.accessorResolver().forSession(
                SessionContextConverter.toConnectorSession(context, tableRef.catalog(), tableRef.schema()))
                .resolveSnapshotAwareMetadata(
                        tableRef.catalog(), tableRef.schema(), tableRef.table());
        if (metadata == null) {
            throw new PangrovaException(
                    PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Index builds require immutable snapshot metadata for " + tableRef);
        }
        if (!materializeDataFiles) {
            var snapshot = metadata.currentSnapshotId().orElse(
                    org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT);
            return new IndexBuildInput(snapshot, List.of());
        }
        return metadata.currentSnapshotFiles().map(snapshot -> new IndexBuildInput(snapshot.snapshotId(),
                snapshot.files().stream().map(IndexDdlExecutor::toDataFileInfo).toList()))
                .orElseGet(() -> new IndexBuildInput("", List.of()));
    }

    private static org.pangrova.indexing.build.DataFileInfo toDataFileInfo(
            SnapshotDataFile file) {
        return new org.pangrova.indexing.build.DataFileInfo(
                file.path(), file.rowCount(), file.sizeBytes(), file.format());
    }

    private record BuildAdmission(IndexDescriptor descriptor, String nativeAttempt) {}

    private record IndexBuildInput(
            String sourceSnapshot,
            List<org.pangrova.indexing.build.DataFileInfo> dataFiles) {

        private IndexBuildInput {
            sourceSnapshot = sourceSnapshot == null ? "" : sourceSnapshot;
            dataFiles = List.copyOf(dataFiles);
        }
    }

    private static IndexType parseIndexType(String typeStr) {
        try {
            return IndexType.valueOf(typeStr.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR,
                    "Unknown index type: " + typeStr);
        }
    }

    private static List<TypedRow> buildCreateResult(String indexId, IndexState state) {
        return List.of(TypedRow.builder()
                .putString("index_id", indexId)
                .putString("state", state.name())
                .build());
    }

    private static TypedRow descriptorToRow(IndexDescriptor d) {
        return descriptorRow(d).build();
    }

    private static TypedRow.Builder descriptorRow(IndexDescriptor d) {
        var builder = TypedRow.builder()
                .putString("index_name", d.indexName())
                .putString("index_type", d.indexType().name())
                .putString("columns", String.join(", ", d.columnNames()))
                .putString("state", d.state().name())
                .putString("stale_reason", d.staleReason())
                .putString("created_at", d.createdAt() != null ? d.createdAt().toString() : "");
        // VECTOR-specific metadata in SHOW INDEXES output
        if (d.indexType() == IndexType.VECTOR) {
            builder.putString("algorithm", d.properties().getOrDefault("algorithm", ""));
            builder.putString("metric", d.properties().getOrDefault("metric", ""));
        } else if (d.indexType() == IndexType.INVERTED) {
            builder.putString("algorithm", d.properties().getOrDefault("analyzer", ""));
            builder.putString("metric", "");
        } else {
            builder.putString("algorithm", "");
            builder.putString("metric", "");
        }
        // Preserve the positional contract of the existing result columns.
        return builder.putString("index_id", d.indexId())
                .putInt("generation", d.generation())
                .putString("build_snapshot_id", d.buildSnapshotId() == null ? "" : d.buildSnapshotId())
                .putString("last_indexed_snapshot_id",
                        d.lastIndexedSnapshotId() == null ? "" : d.lastIndexedSnapshotId())
                .putString("updated_at", d.updatedAt() != null ? d.updatedAt().toString() : "");
    }
}
