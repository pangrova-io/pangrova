package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.scan.PaimonPartitionExtractor;
import org.pangrova.connector.paimon.scan.PaimonPartitionExtractor.SchemaEvolution;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.connector.paimon.scan.PaimonNativeMergeAdmission;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.paimon.handle.PaimonLsmLevel;
import org.pangrova.connector.paimon.handle.PaimonLsmFile;
import org.pangrova.connector.paimon.handle.PaimonPhysicalFile;
import org.pangrova.connector.paimon.handle.PaimonMergePolicy;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonSystemTableHandle;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.handle.PaimonFilesSystemTableSplit;
import org.pangrova.connector.paimon.handle.PaimonSystemTableSplit;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle;
import org.pangrova.connector.paimon.handle.PaimonBranchSystemTableSplit;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.apache.paimon.Snapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Paimon split manager that plans scan splits from table snapshots.
 *
 * <p>Delegates filter construction to {@link PaimonFilterBuilder} and
 * partition/schema-evolution extraction to {@link PaimonPartitionExtractor}.</p>
 */
public class PaimonSplitManager implements ConnectorSplitManager {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonSplitManager.class);

    private final String catalogName;
    private final Catalog catalog;
    private final PaimonSplitRegistry splitRegistry;

    public PaimonSplitManager(String catalogName, Catalog catalog, PaimonSplitRegistry splitRegistry) {
        this.catalogName = org.pangrova.common.validation.Preconditions.requireText(catalogName, "catalogName");
        this.catalog = catalog;
        this.splitRegistry = splitRegistry;
    }

    private String qualifiedName(PaimonTableHandle base, String tableName) {
        return String.join(".", catalogName, base.schemaName(), tableName);
    }

    @Override
    public ConnectorSplitSource getBoundSplits(ConnectorTransactionHandle transaction,
            ConnectorSession session, ConnectorMetadata metadata, ConnectorReadSelection binding,
            DynamicFilter dynamicFilter, Constraint constraint, SplitPlanningBudget budget) {
        budget.check(0);
        if (binding.state() == ReadSnapshotState.EMPTY) {
            throw new IllegalArgumentException("An empty binding has no splits to enumerate");
        }
        if (binding.handle() instanceof PaimonFilesTableHandle files && files.partitionEntries()) {
            for (var manifest : files.manifests()) {
                if (!manifest.context().hasPartitionIndex()) continue;
                if (!(metadata instanceof PaimonMetadata owner) || !owner.ownsReadContext(catalog, splitRegistry)) {
                    throw new IllegalArgumentException("Paimon partition index requires the original catalog owner");
                }
                var authority = PaimonSplitRegistry.authority(session);
                try (var permit = authority.enterOperation()) {
                    splitRegistry.requireActiveQuery(authority);
                    budget.check(files.manifests().size());
                    // One pass to verify the snapshot bytes and one to reopen its SDK identity.
                    long bytes = Math.multiplyExact(2L, files.snapshot().getLength());
                    for (var source : files.manifests()) bytes = Math.addExact(bytes, source.length());
                    if (bytes > Integer.MAX_VALUE) {
                        throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED,
                                "Paimon partition metadata exceeds a single stage reservation");
                    }
                    int requested = Math.toIntExact(bytes);
                    int granted = budget.encodedMetadata().reserve(requested);
                    if (granted != requested) {
                        budget.encodedMetadata().refund(granted);
                        throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED,
                                "Paimon partition index exceeds the remaining stage metadata budget");
                    }
                    owner.validateReadBinding(session, binding);
                    budget.check(files.manifests().size());
                    return fileManifests(files);
                }
            }
        }
        if (!(binding.handle() instanceof PaimonTableHandle handle)
                || !(metadata instanceof PaimonMetadata paimonMetadata)
                || !paimonMetadata.ownsReadContext(catalog, splitRegistry)) {
            metadata.validateReadBinding(session, binding);
            return getSplits(session, binding.handle(), constraint, budget);
        }
        ConnectorQueryAuthority authority = PaimonSplitRegistry.authority(session);
        try (var permit = authority.enterOperation()) {
            splitRegistry.requireActiveQuery(authority);
            // Use the actual metadata owner that was just proven to share this
            // Catalog and registry; neither a session alias nor a bare table leaf
            // establishes the qualified physical source.
            String sourceId = String.join(".",
                    org.pangrova.common.validation.Preconditions.requireText(
                            paimonMetadata.getCatalogName(), "catalogName"),
                    handle.schemaName(), handle.tableName());
            return planPhysicalSplits(session, new PhysicalReadSource(handle, sourceId),
                    constraint, null, binding.sourceIdentity(), scanBudget(budget, authority));
        }
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorTableHandle table,
            DynamicFilter dynamicFilter,
            Constraint constraint) {
        return getSplits(session, table, constraint, SplitPlanningBudget.standard());
    }

    private ConnectorSplitSource getSplits(ConnectorSession session, ConnectorTableHandle table,
            Constraint constraint, SplitPlanningBudget budget) {
        ConnectorQueryAuthority authority = PaimonSplitRegistry.authority(session);
        try (var permit = authority.enterOperation()) {
            if (table instanceof PaimonBranchTableHandle branches) {
                if (!branches.bound()) {
                    throw new IllegalStateException("Paimon branches must be bound before split planning");
                }
                budget.check(branches.directories().size());
                return ConnectorSplitSource.fixed(branches.directories().stream()
                        .map(directory -> (ConnectorSplit) new PaimonBranchSystemTableSplit(
                                qualifiedName(branches.baseTable(), branches.tableName()),
                                branches.sourceIdentity(), directory))
                        .toList());
            }
            if (table instanceof PaimonFilesTableHandle files) {
                if (!files.bound()) throw new IllegalStateException("Paimon files must be bound before split planning");
                budget.check(files.manifests().size());
                if (files.manifests().stream().anyMatch(source -> source.context().hasPartitionIndex())) {
                    throw new IllegalArgumentException("Paimon partition index requires bound split planning");
                }
                return fileManifests(files);
            }
            if (table instanceof PaimonSystemTableHandle system) {
                if (!system.bound()) {
                    throw new IllegalStateException("Paimon system table must be bound before split planning");
                }
                budget.check(system.objects().size());
                return ConnectorSplitSource.fixed(system.objects().stream()
                        .map(object -> (ConnectorSplit) new PaimonSystemTableSplit(
                                qualifiedName(system.baseTable(), system.tableName()),
                                system.sourceIdentity(), system.kind(), object))
                        .toList());
            }
            var handle = (PaimonTableHandle) table;
            // Direct SDK readers have no owned metadata selector. Preserve their
            // historical leaf identity rather than pretending it is a qualified read.
            return planPhysicalSplits(session, new PhysicalReadSource(handle, handle.tableName()),
                    constraint, authority, null, scanBudget(budget, authority));
        }
    }

    private ConnectorSplitSource fileManifests(PaimonFilesTableHandle files) {
        return ConnectorSplitSource.fixed(files.manifests().stream()
                .map(source -> (ConnectorSplit) new PaimonFilesSystemTableSplit(
                        qualifiedName(files.baseTable(), files.tableName()), source))
                .toList());
    }

    private record PhysicalReadSource(PaimonTableHandle handle, String sourceId) {}

    private ConnectorSplitSource planPhysicalSplits(ConnectorSession session, PhysicalReadSource source,
            Constraint constraint,
            ConnectorQueryAuthority sdkReaderAuthority, String bindingIdentity, PaimonScanBudget planning) {
        planning.check(0);
        var handle = source.handle();
        FileStoreTable table = PaimonReadBinder.requireSelectedTable(loadFreshTable(handle), handle);
        Snapshot snapshot = PaimonReadBinder.validateSelected(table, handle, bindingIdentity);
        if (handle.incrementalRange().isPresent()) {
            var range = handle.incrementalRange().orElseThrow();
            return getActiveIncrementalSplits(session, table, source, snapshot, range,
                    constraint, sdkReaderAuthority, planning);
        }
        return getActiveSplits(table, source, snapshot, constraint, sdkReaderAuthority, planning);
    }

    private ConnectorSplitSource getActiveSplits(FileStoreTable selectedTable, PhysicalReadSource source,
            Snapshot snapshot, Constraint constraint, ConnectorQueryAuthority sdkReaderAuthority,
            PaimonScanBudget planning) {
        var paimonTable = source.handle();
        FileStoreTable scanTable;
        boolean physicalTable = selectedTable instanceof AppendOnlyFileStoreTable
                || selectedTable instanceof PrimaryKeyFileStoreTable;
        boolean pinned = snapshot != null && paimonTable.snapshotId().isPresent() && physicalTable;
        if (pinned) {
            scanTable = PaimonSnapshotScanView.open(selectedTable, paimonTable, snapshot);
        } else if (paimonTable.snapshotId().isPresent()) {
            scanTable = "true".equals(paimonTable.properties().get(PaimonTableHandle.CURRENT_SCHEMA_PROPERTY))
                    ? selectedTable.copyWithoutTimeTravel(Map.of("scan.snapshot-id",
                            Long.toString(paimonTable.snapshotId().orElseThrow())))
                    : applyTimeTravel(selectedTable, paimonTable.snapshotId().orElseThrow());
        } else {
            scanTable = applyTimeTravelHints(selectedTable, paimonTable.properties());
        }
        String changelogProducer = resolveChangelogProducer(scanTable);
        TableSplitContext ctx = buildTableContext(scanTable, changelogProducer);
        List<ConnectorSplit> splits = planSplits(scanTable, source.sourceId(), ctx, constraint,
                sdkReaderAuthority, planning, pinned ? snapshot : null);
        PaimonReadBinder.validateSelected(selectedTable, paimonTable);
        LOG.debug("event=splits_planned count={} table={}.{} changelog_producer={} partitioned={} snapshotId={}",
                splits.size(), paimonTable.schemaName(), paimonTable.tableName(),
                changelogProducer, !scanTable.partitionKeys().isEmpty(),
                paimonTable.snapshotId().orElse(-1L));
        return ConnectorSplitSource.fixed(splits);
    }

    private ConnectorSplitSource getActiveIncrementalSplits(ConnectorSession session, FileStoreTable selectedTable,
            PhysicalReadSource source, Snapshot target, SnapshotRange range, Constraint constraint,
            ConnectorQueryAuthority sdkReaderAuthority, PaimonScanBudget planning) {
        var paimonTable = source.handle();
        long fromSnapshotId = range.fromInclusive();
        long toSnapshotId = range.toInclusive();
        planning.checkSnapshotRange(fromSnapshotId, toSnapshotId);
        if (fromSnapshotId == toSnapshotId) return ConnectorSplitSource.fixed(List.of());
        boolean verified = "true".equals(
                session.getProperties().get(ConnectorSession.INTERNAL_MATERIALIZATION_EXECUTION));
        String tableName = paimonTable.tableName();
        LOG.debug("event=incremental_splits_start table={}.{} from_snapshot={} to_snapshot={}",
                paimonTable.schemaName(), tableName, fromSnapshotId, toSnapshotId);

        List<ConnectorSplit> splits = planIncrementalSplits(selectedTable, source, target, range,
                constraint, sdkReaderAuthority, planning, verified);
        PaimonReadBinder.validateSelected(selectedTable, paimonTable);
        planning.check(splits.size());
        LOG.debug("event=incremental_splits_complete table={}.{} split_count={}",
                paimonTable.schemaName(), tableName, splits.size());
        return ConnectorSplitSource.fixed(splits);
    }

    private static PaimonScanBudget scanBudget(SplitPlanningBudget stage, ConnectorQueryAuthority authority) {
        return new PaimonScanBudget(stage, authority::isClosed, authority::enterOperation,
                PaimonScanBudget.MAX_METADATA_CANDIDATES);
    }

    private Table loadFreshTable(PaimonTableHandle handle) {
        Identifier id = PaimonTableIdentity.physicalIdentifier(catalog, handle.schemaName(), handle.tableName());
        try {
            return PaimonTableIdentity.loadFresh(catalog, id);
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found: " + id, e);
        }
    }

    /**
     * Creates a time-travel view of the table pinned to a specific snapshot.
     * Uses Paimon's {@code scan.snapshot-id} option to read from a historical snapshot.
     *
     * @throws ConnectorException with CONNECTOR_SNAPSHOT_NOT_FOUND if the snapshot does not exist
     */
    private static FileStoreTable applyTimeTravel(FileStoreTable table, long snapshotId) {
        try {
            org.apache.paimon.Snapshot snapshot = table.snapshotManager().snapshot(snapshotId);
            if (snapshot == null) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND,
                        "Snapshot not found: snapshot-id=" + snapshotId
                                + " does not exist in table '" + table.name() + "'");
            }
        } catch (ConnectorException ce) {
            throw ce;
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND,
                    "Snapshot not found: snapshot-id=" + snapshotId
                            + " does not exist in table '" + table.name() + "'", e);
        }
        return table.copy(Map.of("scan.snapshot-id", Long.toString(snapshotId)));
    }

    /**
     * Creates a time-travel view of the table pinned to a named tag.
     * Uses Paimon's {@code scan.tag-name} option to read from a tagged snapshot.
     *
     * @throws ConnectorException with CONNECTOR_TAG_NOT_FOUND if the tag does not exist
     */
    private static FileStoreTable applyTimeTravelByTag(FileStoreTable table, String tagName) {
        boolean tagExists = table.tagManager().tags().values().stream()
                .anyMatch(names -> names.contains(tagName));
        if (!tagExists) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TAG_NOT_FOUND,
                    "Tag not found: tag-name='" + tagName
                            + "' does not exist in table '" + table.name() + "'");
        }
        return table.copy(Map.of("scan.tag-name", tagName));
    }

    /**
     * Applies time-travel hints from table properties if present.
     *
     * <p>Supports two hint keys (mutually exclusive, snapshot-id takes precedence):</p>
     * <ul>
     *   <li>{@code scan.snapshot-id} — pin to a specific snapshot ID</li>
     *   <li>{@code scan.tag-name} — pin to a named tag</li>
     * </ul>
     *
     * @param table the fresh table loaded from catalog
     * @param properties the table handle properties (from query hints)
     * @return the table, possibly wrapped with time-travel configuration
     * @throws ConnectorException if snapshot-id is not a valid number or does not exist
     */
    private static FileStoreTable applyTimeTravelHints(FileStoreTable table, Map<String, String> properties) {
        String snapshotIdHint = properties.get("scan.snapshot-id");
        String tagNameHint = properties.get("scan.tag-name");

        if (snapshotIdHint != null && !snapshotIdHint.isBlank()) {
            long snapshotId;
            try {
                snapshotId = Long.parseLong(snapshotIdHint.trim());
            } catch (NumberFormatException e) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                        "Invalid scan.snapshot-id hint: '" + snapshotIdHint
                                + "' is not a valid snapshot ID (must be a numeric value)", e);
            }
            return applyTimeTravel(table, snapshotId);
        }

        if (tagNameHint != null && !tagNameHint.isBlank()) {
            return applyTimeTravelByTag(table, tagNameHint.trim());
        }

        return table;
    }

    private List<ConnectorSplit> planSplits(
            FileStoreTable table, String tableName, TableSplitContext ctx, Constraint constraint,
            ConnectorQueryAuthority sdkReaderAuthority, PaimonScanBudget planning, Snapshot snapshot) {
        Predicate paimonFilter = PaimonFilterBuilder.build(table.rowType(), constraint);
        if (paimonFilter != null) {
            LOG.debug("event=paimon_predicate_pushdown table={}", tableName);
        }

        // Consumer-id passthrough: when configured, Paimon tracks consumption
        // progress per consumer and resumes from the last committed snapshot.
        String consumerId = table.options().get("consumer-id");
        if (consumerId != null && !consumerId.isBlank()) {
            LOG.debug("event=consumer_id_passthrough table={} consumer_id={}", tableName, consumerId);
        }

        // Sequence.field passthrough: when configured, Paimon uses the specified
        // field to determine merge order instead of file sequence number.
        String sequenceField = table.options().get("sequence.field");
        if (sequenceField != null && !sequenceField.isBlank()) {
            LOG.debug("event=sequence_field_configured table={} sequence_field={}", tableName, sequenceField);
        }

        var readMode = SplitReadMode.full(ctx.primaryKeys.isEmpty() ? "APPEND" : "PRIMARY_KEY");
        return convertSplits(tableName, ctx, table, readMode, planning.plan(table, paimonFilter, snapshot),
                sdkReaderAuthority, planning, true);
    }

    private List<ConnectorSplit> convertSplits(String tableName, TableSplitContext ctx,
            FileStoreTable table, SplitReadMode readMode, List<Split> paimonSplits,
            ConnectorQueryAuthority sdkReaderAuthority, PaimonScanBudget planning, boolean fullSnapshot) {
        long count = 0;
        boolean requiresAdditionalMergeAdmission = false;
        for (Split split : paimonSplits) {
            boolean merge = fullSnapshot && requiresSnapshotMerge(ctx, split);
            requiresAdditionalMergeAdmission |= merge && !ctx.needsMerge;
            if (!merge && split instanceof DataSplit data) {
                count += data.dataFiles() == null ? 0 : data.dataFiles().size();
            } else {
                count++;
            }
            planning.check(count);
        }
        if (requiresAdditionalMergeAdmission && "PARTIAL_UPDATE".equals(ctx.mergeEngine)) {
            PaimonNativeMergeAdmission.validatePartialUpdate(table);
        }
        var evolution = new SchemaEvolution(table);
        List<ConnectorSplit> result = new ArrayList<>((int) count);
        for (Split split : paimonSplits) {
            planning.check(result.size());
            if (fullSnapshot && requiresSnapshotMerge(ctx, split)) {
                result.add(buildSplit(tableName, split, ctx, table, evolution, readMode, sdkReaderAuthority, true));
            } else {
                expandPhysicalSplit(result, tableName, split, ctx, table, evolution, readMode,
                        sdkReaderAuthority, planning);
            }
        }
        planning.check(result.size());
        return List.copyOf(result);
    }

    private static boolean requiresSnapshotMerge(TableSplitContext ctx, Split split) {
        // A DV-enabled primary-key table can still have a batch split that
        // requires the SDK merge: merge-on-read exposes uncompacted Level-0
        // data alongside older DV-filtered files. Preserve that exact cohort,
        // not independent physical files. Raw-convertible cohorts keep the
        // original per-file DV path; incremental/changelog is unchanged.
        return ctx.needsMerge || (!ctx.primaryKeys.isEmpty() && ctx.deletionVectorsEnabled
                && split instanceof DataSplit data && !data.rawConvertible());
    }

    private record SplitReadMode(String name, long fromSnapshotId, long toSnapshotId) {
        static SplitReadMode full(String name) {
            return new SplitReadMode(name, 0L, 0L);
        }

        static SplitReadMode incremental(SnapshotRange range) {
            return new SplitReadMode("INCREMENTAL", range.fromInclusive(), range.toInclusive());
        }
    }

    /** Plans an SQL append interval or an already verified internal materialization range. */
    private List<ConnectorSplit> planIncrementalSplits(FileStoreTable table, PhysicalReadSource source,
            Snapshot target, SnapshotRange range, Constraint constraint,
            ConnectorQueryAuthority sdkReaderAuthority, PaimonScanBudget planning, boolean verified) {
        FileStoreTable incrementalView = PaimonSnapshotScanView.openIncremental(
                table, source.handle(), target, range);

        Predicate paimonFilter = PaimonFilterBuilder.build(incrementalView.rowType(), constraint);
        List<Split> splits;
        if (verified) {
            splits = planning.plan(incrementalView, paimonFilter, target);
        } else {
            splits = planning.withPlanningTable(incrementalView, target,
                    (view, io) -> PaimonAppendRangeScan.plan(view, target, range, paimonFilter, planning));
        }

        String changelogProducer = resolveChangelogProducer(incrementalView);
        TableSplitContext ctx = buildTableContext(incrementalView, changelogProducer);
        return convertSplits(source.sourceId(), ctx, incrementalView, SplitReadMode.incremental(range),
                splits, sdkReaderAuthority, planning, false);
    }

    private void expandPhysicalSplit(List<ConnectorSplit> splits, String tableName, Split paimonSplit,
            TableSplitContext ctx, Table table, SchemaEvolution evolution, SplitReadMode readMode,
            ConnectorQueryAuthority sdkReaderAuthority, PaimonScanBudget planning) {
        if (!(paimonSplit instanceof DataSplit dataSplit)) {
            splits.add(buildSplit(tableName, paimonSplit, ctx, table, evolution, readMode,
                    sdkReaderAuthority, ctx.needsMerge));
            return;
        }
        List<DataFileMeta> dataFiles = dataSplit.dataFiles();
        if (dataFiles == null || dataFiles.isEmpty()) return;
        requireDataSplit(dataSplit);
        if (dataFiles.size() == 1) {
            splits.add(buildSplit(tableName, paimonSplit, ctx, table, evolution, readMode,
                    sdkReaderAuthority, ctx.needsMerge));
            return;
        }
        int bucketId = dataSplit.bucket();
        Map<String, String> partitionValues =
                PaimonPartitionExtractor.extractPartitionValues(paimonSplit, table);
        Set<DataFileMeta> seenFiles = new HashSet<>();
        for (int ordinal = 0; ordinal < dataFiles.size(); ordinal++) {
            var file = dataFiles.get(ordinal);
            planning.check(splits.size());
            if (!seenFiles.add(file)) {
                throw new IllegalStateException(
                        "SDK split contains duplicate data file identities: " + file.fileName());
            }
            long registryId = sdkReaderAuthority == null ? PaimonSplit.NO_SDK_READER
                    : splitRegistry.register(sdkReaderAuthority, table,
                            dataSplit.filterDataFile(file::equals).orElseThrow());
            String filePath = PaimonDataFileExtractor.buildFilePath(dataSplit, file);
            PaimonPhysicalFile physical = physicalFile(filePath, file);
            var schemaEvolution = evolution.forSource(file.schemaId(), file.fileFormat());
            PaimonLsmLevel singleLevel = new PaimonLsmLevel(
                    file.level(), List.of(new PaimonLsmFile(physical,
                            file.minSequenceNumber(), file.maxSequenceNumber(),
                            PaimonDataFileExtractor.deletionVector(dataSplit, ordinal),
                            schemaEvolution.columnMappings(), schemaEvolution.typePromotions())), file.rowCount());
            splits.add(new PaimonSplit(
                    tableName, registryId, file.rowCount(),
                    bucketId, ctx.primaryKeys, ctx.mergeEngine, ctx.changelogProducer,
                    dataSplit.snapshotId(), readMode.fromSnapshotId(), readMode.toSnapshotId(), readMode.name(),
                    List.of(singleLevel),
                    false, ctx.deletionVectorsEnabled,
                    ctx.aggregationSpecs, ctx.changelogMode, partitionValues,
                    schemaEvolution.columnMappings(), schemaEvolution.typePromotions(),
                    physical, ctx.mergePolicy));
        }
    }

    private ConnectorSplit buildSplit(
            String tableName, Split paimonSplit,
            TableSplitContext ctx, Table table, SchemaEvolution evolution, SplitReadMode readMode,
            ConnectorQueryAuthority sdkReaderAuthority, boolean needsMerge) {
        DataSplit dataSplit = requireDataSplit(paimonSplit);
        int bucketId = dataSplit.bucket();
        Map<String, String> partitionValues =
                PaimonPartitionExtractor.extractPartitionValues(paimonSplit, table);

        if (!partitionValues.isEmpty()) {
            LOG.debug("event=paimon_partition_extracted table={} bucket={} partitions={}",
                    tableName, bucketId, partitionValues);
        }

        DataFileMeta primary = dataSplit.dataFiles().get(0);
        var schemaEvolution = evolution.forSource(primary.schemaId(), primary.fileFormat());
        String primaryFilePath = PaimonDataFileExtractor.buildFilePath(dataSplit, primary);
        List<PaimonLsmLevel> lsmLevels =
                PaimonDataFileExtractor.extractLsmLevels(evolution, dataSplit);

        long registryId = sdkReaderAuthority == null ? PaimonSplit.NO_SDK_READER
                : splitRegistry.register(sdkReaderAuthority, table, paimonSplit);
        return new PaimonSplit(
                tableName, registryId, paimonSplit.rowCount(),
                bucketId, ctx.primaryKeys, ctx.mergeEngine, ctx.changelogProducer,
                dataSplit.snapshotId(), readMode.fromSnapshotId(), readMode.toSnapshotId(), readMode.name(), lsmLevels,
                needsMerge, ctx.deletionVectorsEnabled,
                ctx.aggregationSpecs, ctx.changelogMode, partitionValues,
                schemaEvolution.columnMappings(), schemaEvolution.typePromotions(),
                physicalFile(primaryFilePath, primary), ctx.mergePolicy);
    }

    private static DataSplit requireDataSplit(Split split) {
        if (!(split instanceof DataSplit data) || data.dataFiles().isEmpty() || data.snapshotId() <= 0) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_READ_ERROR,
                    "Native Paimon scan requires physical files from an exact SDK snapshot");
        }
        return data;
    }

    private static PaimonPhysicalFile physicalFile(String path, DataFileMeta file) {
        return new PaimonPhysicalFile(path, file.fileFormat(), file.fileSize(), file.rowCount(), file.schemaId());
    }

    // ── Table context ──

    private static TableSplitContext buildTableContext(Table table, String changelogProducer) {
        Map<String, String> options = table.options();
        List<String> primaryKeys = table.primaryKeys();
        String mergeEngine = options.getOrDefault("merge-engine", "DEDUPLICATE")
                .replace("-", "_").toUpperCase(Locale.ROOT);
        boolean deletionVectorsEnabled = "true".equalsIgnoreCase(
                options.getOrDefault("deletion-vectors.enabled", "false"));
        boolean changelogMode = isChangelogCapable(changelogProducer);
        boolean needsMerge = !primaryKeys.isEmpty() && !deletionVectorsEnabled;
        if (needsMerge && "PARTIAL_UPDATE".equals(mergeEngine)) {
            PaimonNativeMergeAdmission.validatePartialUpdate(table);
        }

        Map<String, String> aggregationSpecs = Map.of();
        if ("AGGREGATION".equals(mergeEngine)) {
            aggregationSpecs = extractAggregationSpecs(table);
        }

        return new TableSplitContext(
                primaryKeys, mergeEngine, changelogProducer,
                needsMerge, deletionVectorsEnabled, changelogMode,
                aggregationSpecs, mergePolicy(options, mergeEngine));
    }

    private static PaimonMergePolicy mergePolicy(Map<String, String> options, String engine) {
        var sdkOptions = org.apache.paimon.options.Options.fromMap(options);
        boolean ignore = sdkOptions.get(org.apache.paimon.CoreOptions.IGNORE_DELETE);
        boolean remove = switch (engine) {
            case "PARTIAL_UPDATE" ->
                sdkOptions.get(org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE);
            case "AGGREGATION" -> sdkOptions.get(org.apache.paimon.CoreOptions.AGGREGATION_REMOVE_RECORD_ON_DELETE);
            default -> false;
        };
        return new PaimonMergePolicy(ignore, remove);
    }

    private static Map<String, String> extractAggregationSpecs(Table table) {
        Map<String, String> specs = new LinkedHashMap<>();
        var options = new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(table.options()));
        for (String name : table.rowType().getFieldNames()) {
            if (!table.primaryKeys().contains(name)) {
                String function = org.apache.paimon.mergetree.compact.aggregate.AggregateMergeFunction.getAggFuncName(
                        name, options, table.primaryKeys(), options.sequenceField());
                String normalized = function.toUpperCase(java.util.Locale.ROOT);
                PaimonNativeMergeAdmission.validateAggregation(name, normalized,
                        table.rowType().getTypeAt(table.rowType().getFieldNames().indexOf(name)), options);
                specs.put(name, normalized);
            }
        }
        return Map.copyOf(specs);
    }

    private static String resolveChangelogProducer(Table table) {
        String value = table.options().getOrDefault("changelog-producer", "NONE");
        return value.replace("-", "_").toUpperCase(Locale.ROOT);
    }

    private static boolean isChangelogCapable(String changelogProducer) {
        return "LOOKUP".equals(changelogProducer)
                || "FULL_COMPACTION".equals(changelogProducer);
    }

    private record TableSplitContext(
            List<String> primaryKeys,
            String mergeEngine,
            String changelogProducer,
            boolean needsMerge,
            boolean deletionVectorsEnabled,
            boolean changelogMode,
            Map<String, String> aggregationSpecs,
            PaimonMergePolicy mergePolicy) {}
}
