package org.pangrova.connector.iceberg.write;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;
import org.pangrova.connector.iceberg.read.IcebergPositionDeletes;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.function.ObjLongConsumer;

/**
 * Executes Iceberg table compaction by rewriting data files that have
 * associated delete files, materializing deletion vectors (DVs) into
 * new clean data files.
 *
 * <p>For each data file with associated delete files (position deletes
 * or deletion vectors), this executor reads surviving rows, writes them
 * to a new Parquet file, and atomically replaces old data + delete files
 * via {@link RewriteFiles}.</p>
 */
public final class IcebergCompactionExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergCompactionExecutor.class);

    private static final Schema POS_DELETE_SCHEMA = new Schema(
            Types.NestedField.required(2147483546, "file_path", Types.StringType.get()),
            Types.NestedField.required(2147483545, "pos", Types.LongType.get()));

    /** Default target size for merged data files. */
    public static final long DEFAULT_TARGET_FILE_SIZE_BYTES = TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT;

    private static final long MAX_RECLUSTER_BYTES = 64L * 1024 * 1024;
    private static final long MAX_RECLUSTER_ROWS = 100_000L;
    private static final int MAX_RECLUSTER_FILES = 1_024;
    private static final int RECLUSTER_CHECK_ROWS = 4_096;
    /**
     * Largest source-file scope one official single-snapshot RewriteFiles commit was measured to
     * accept on a 2 GiB heap; the official SDK offers no bounded or streaming commit contract.
     */
    public static final int MAX_COMPACTION_SOURCE_FILES = 1_500_000;
    // Independent finite inventory bound for repartitioning fan-out; not an output heap measurement.
    private static final int MAX_EVOLVED_OUTPUT_FILES = MAX_COMPACTION_SOURCE_FILES;
    public static final String COMPACTION_RUN = "pangrova.compaction.run-id";
    public static final String RECLUSTER_RUN = "pangrova.recluster.run-id";
    public static final String RECLUSTER_GENERATION = "pangrova.recluster.generation";

    private IcebergCompactionExecutor() {}

    /** Writes one disjoint set of replacement files without publishing a snapshot. */
    public static List<String> stageRecluster(Table table, SortOrder order, UUID attemptId,
            Consumer<List<Record>> arrange, Runnable requireActive) {
        return stageRecluster(table, order, attemptId, arrange, requireActive, Expressions.alwaysTrue());
    }

    /** Stages only whole partitions selected by the bound identity predicate. */
    public static List<String> stageRecluster(Table table, SortOrder order, UUID attemptId,
            Consumer<List<Record>> arrange, Runnable requireActive, Expression scope) {
        Snapshot base = table.currentSnapshot();
        if (base == null) return List.of();
        long target = configuredTarget(table);
        if (target <= 0) throw new IllegalArgumentException("RECLUSTER target file size must be positive");
        var groups = planClustering(table, base, scope);
        List<String> fragments = new ArrayList<>();
        for (List<FileScanTask> group : groups.values()) {
            var rows = new ArrayList<Record>();
            long expectedRows = readReclusterGroup(table, group, rows, requireActive);
            if (!rows.isEmpty()) {
                requireActive.run();
                arrange.accept(rows);
                var files = writeReclusterGroup(table, order, attemptId, target, group.get(0), rows,
                        MAX_RECLUSTER_FILES - fragments.size(), requireActive);
                IcebergCompactionRows.requireFinalizedRows(files, expectedRows);
                files.forEach(file -> fragments.add(ContentFileParser.toJson(file, table.spec())));
            }
        }
        requireActive.run();
        return List.copyOf(fragments);
    }

    private static long readReclusterGroup(Table table, List<FileScanTask> group,
            List<Record> rows, Runnable requireActive) {
        long expected = 0;
        for (var task : group) {
            requireActive.run();
            // The selected whole-file Parquet cohort can have identity fields
            // supplied by its original manifest. Reuse the SDK exact-row reader
            // used by COMPACT rather than a physical projection without constants.
            var observed = IcebergCompactionRows.readExactDeleteEffect(table, task, rows::add, requireActive);
            if (observed.physicalRows() != task.file().recordCount()
                    || observed.survivingRows() != task.file().recordCount()) {
                throw new IllegalStateException("RECLUSTER source scan differs from original row count");
            }
            expected = Math.addExact(expected, observed.physicalRows());
        }
        return expected;
    }

    private static List<DataFile> writeReclusterGroup(Table table, SortOrder order, UUID attemptId,
            long target, FileScanTask sample, List<Record> rows, int remainingFiles, Runnable requireActive) {
        var budget = IcebergRollingDataFiles.OutputBudget.limited(remainingFiles, Long.MAX_VALUE, requireActive);
        var prefix = table.location() + "/data/recluster-" + attemptId + "-";
        try (var output = new IcebergRollingDataFiles(table, table.schema(), sample.spec(),
                sample.file().partition(), target, order, prefix, FileFormat.PARQUET, budget)) {
            for (int i = 0; i < rows.size(); i++) {
                if ((i & (RECLUSTER_CHECK_ROWS - 1)) == 0) requireActive.run();
                output.write(rows.get(i));
            }
            return output.finish();
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to write RECLUSTER data files", failure);
        }
    }

    /** Publishes only the replacement files produced for the winning attempt and exact base. */
    public static boolean publishRecluster(Table table, SortOrder order, UUID runId, String generation,
            UUID attemptId, List<String> fragments) {
        return publishRecluster(table, order, runId, generation, attemptId, fragments, Expressions.alwaysTrue());
    }

    /** Recomputes the same scope at publication; no staged path can add or remove another partition. */
    public static boolean publishRecluster(Table table, SortOrder order, UUID runId, String generation,
            UUID attemptId, List<String> fragments, Expression scope) {
        Snapshot base = table.currentSnapshot();
        var groups = base == null ? Map.<StructLikeWrapper, List<FileScanTask>>of()
                : planClustering(table, base, scope);
        Set<DataFile> previous = new HashSet<>();
        Map<StructLikeWrapper, Long> remaining = new LinkedHashMap<>();
        var partitionType = table.spec().partitionType();
        groups.forEach((partition, tasks) -> {
            long rows = 0;
            for (FileScanTask task : tasks) {
                previous.add(task.file());
                rows = Math.addExact(rows, task.file().recordCount());
            }
            if (rows != 0) remaining.put(partition, rows);
        });
        if (fragments.size() > MAX_RECLUSTER_FILES) {
            throw new IllegalArgumentException("RECLUSTER received too many replacement files");
        }
        Set<DataFile> replacement = new HashSet<>();
        Set<String> paths = new HashSet<>();
        // Validate the exact representation emitted by the same SDK FileIO as the writer.
        // For example Hadoop serializes file:///warehouse as file:/warehouse. Never normalize
        // an untrusted fragment, translate storage authorities, or discard URI components.
        String prefix = table.io().newOutputFile(table.location() + "/data/recluster-" + attemptId + "-").location();
        for (String fragment : fragments) {
            DataFile file = parseReclusterFile(fragment, table.spec(), order, prefix);
            if (!paths.add(file.path().toString())) {
                throw new IllegalArgumentException("RECLUSTER replacement repeats a data file");
            }
            var partition = StructLikeWrapper.forType(partitionType).set(file.partition());
            long rowsLeft = remaining.getOrDefault(partition, 0L) - file.recordCount();
            if (rowsLeft < 0) {
                throw new IllegalArgumentException("RECLUSTER replacement exceeds the admitted partition row count");
            }
            if (table.io().newInputFile(file.path().toString()).getLength() != file.fileSizeInBytes()) {
                throw new IllegalArgumentException("RECLUSTER replacement size differs from the staged object");
            }
            remaining.put(partition, rowsLeft);
            replacement.add(file);
        }
        if (remaining.values().stream().anyMatch(rows -> rows != 0)) {
            throw new IllegalArgumentException("RECLUSTER replacement does not cover the admitted files");
        }
        if (previous.isEmpty()) return false;
        table.newRewrite()
                .validateFromSnapshot(base.snapshotId())
                .set(RECLUSTER_RUN, runId.toString())
                .set(RECLUSTER_GENERATION, generation)
                .rewriteFiles(previous, replacement)
                .commit();
        return true;
    }

    private static DataFile parseReclusterFile(String fragment, PartitionSpec spec, SortOrder order, String prefix) {
        var content = JsonUtil.parse(fragment, node -> ContentFileParser.fromJson(node, spec));
        if (!(content instanceof DataFile file)) {
            throw new IllegalArgumentException("RECLUSTER requires data-file fragments");
        }
        String path = file.path().toString();
        if (!path.startsWith(prefix) || !path.substring(prefix.length()).matches("[0-9a-f-]{36}\\.parquet")
                || file.format() != FileFormat.PARQUET || file.specId() != spec.specId()
                || !Integer.valueOf(order.orderId()).equals(file.sortOrderId())
                || file.recordCount() <= 0 || file.fileSizeInBytes() <= 0) {
            throw new IllegalArgumentException("RECLUSTER replacement differs from the winning attempt");
        }
        return file;
    }

    private static Map<StructLikeWrapper, List<FileScanTask>> planClustering(Table table, Snapshot snapshot,
            Expression scope) {
        Map<StructLikeWrapper, List<FileScanTask>> groups = new LinkedHashMap<>();
        long bytes = 0;
        long rows = 0;
        int files = 0;
        IcebergManifestCompatibility.requireSelected(table, snapshot);
        try (var tasks = table.newScan().useSnapshot(snapshot.snapshotId()).filter(scope).planFiles()) {
            for (FileScanTask task : tasks) {
                if (task.residual().op() != Expression.Operation.TRUE) {
                    throw new IllegalArgumentException("RECLUSTER predicate does not select whole partitions");
                }
                if (task.spec().specId() != table.spec().specId()
                        || task.file().format() != FileFormat.PARQUET
                        || !task.deletes().isEmpty() || task.start() != 0
                        || task.length() != task.file().fileSizeInBytes()) {
                    throw new UnsupportedOperationException(
                            "RECLUSTER requires Parquet files with the current partition spec and no row deletes;"
                                    + " whole input files required");
                }
                bytes = Math.addExact(bytes, task.file().fileSizeInBytes());
                rows = Math.addExact(rows, task.file().recordCount());
                if (++files > MAX_RECLUSTER_FILES || bytes > MAX_RECLUSTER_BYTES || rows > MAX_RECLUSTER_ROWS) {
                    throw new IllegalArgumentException(
                            "RECLUSTER input exceeds the bounded connector rewrite limit");
                }
                var partition = StructLikeWrapper.forType(table.spec().partitionType()).set(task.file().partition());
                groups.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(task);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to plan Iceberg clustering rewrite", failure);
        }
        return groups;
    }

    /**
     * Compacts the table using Iceberg's bin-pack planner: files carrying deletes
     * are materialized and small files are merged into target-sized outputs.
     *
     * @param table the Iceberg table to compact
     * @return summary with file counts and bytes rewritten
     */
    public static CompactionSummary compact(Table table) {
        return compactAtCurrentHead(table, null, null, null);
    }

    /**
     * Compacts the table with an explicit target output file size.
     *
     * <p>{@code delete-file-threshold=1} is mandatory: the planner default is
     * {@link Integer#MAX_VALUE}, which would silently stop rewriting
     * delete-carrying files and regress the previous behavior.</p>
     *
     * @param table                 the Iceberg table to compact
     * @param targetFileSizeBytes   soft target for each produced data file
     * @return summary with file counts and bytes rewritten
     */
    public static CompactionSummary compact(Table table, long targetFileSizeBytes) {
        return compact(table, targetFileSizeBytes, null);
    }

    /** Stages an admitted candidate inside its original receipt owner's table root. */
    public static CompactionSummary compact(Table table, UUID runId) {
        return compactAtCurrentHead(table, null, runId, table.location() + "/data/");
    }

    /** Records the original admitted maintenance run in the SDK's REPLACE snapshot when supplied. */
    public static CompactionSummary compact(Table table, long targetFileSizeBytes, UUID runId) {
        return compactAtCurrentHead(table, targetFileSizeBytes, runId, null);
    }

    private static CompactionSummary compactAtCurrentHead(Table table, Long requestedTarget, UUID runId,
            String stagedPathPrefix) {
        table.refresh();
        long targetFileSizeBytes = requestedTarget == null ? configuredTarget(table) : requestedTarget;
        if (targetFileSizeBytes <= 0) {
            throw new IllegalArgumentException("targetFileSizeBytes must be positive");
        }
        var baseSnapshot = table.currentSnapshot();
        if (baseSnapshot == null) {
            return new CompactionSummary(0, 0, 0L, 0L, 0);
        }
        requireWithinCommitCeiling(countSourceFiles(table, baseSnapshot));
        var output = new RewriteOutput(targetFileSizeBytes,
                IcebergCompactionOutputPolicy.configuredFormat(table), stagedPathPrefix, stagedPathPrefix == null);

        Set<DataFile> oldDataFiles = new HashSet<>();
        Set<DeleteFile> oldDeleteFiles = new HashSet<>();
        Set<DataFile> newDataFiles = new HashSet<>();
        long totalBytesRewritten = 0L;

        long groupCount = 0;
        boolean evolved = false;
        try (var groups = rewriteGroups(table, baseSnapshot.snapshotId(), targetFileSizeBytes)) {
            for (RewriteFileGroup group : groups) {
                groupCount++;
                if (output.stagedPathPrefix() == null && IcebergCompactionPartitionEvolution.accepts(table, group)) {
                    var files = IcebergCompactionPartitionEvolution.rewrite(table, group.fileScanTasks(),
                            output.targetBytes(), output.format(), MAX_EVOLVED_OUTPUT_FILES - newDataFiles.size());
                    for (var task : group.fileScanTasks()) oldDataFiles.add(task.file());
                    newDataFiles.addAll(files);
                    evolved = true;
                } else if (isMergeableGroup(table, group)) {
                    rewriteGroup(table, group.fileScanTasks(), output, oldDataFiles, oldDeleteFiles, newDataFiles);
                } else {
                    // Mixed partition specs cannot share one output file without the
                    // per-row PartitionKey rewrite; stream each original-spec file separately.
                    for (FileScanTask task : group.fileScanTasks()) {
                        rewriteGroup(table, List.of(task), output, oldDataFiles, oldDeleteFiles, newDataFiles);
                    }
                }
                for (FileScanTask task : group.fileScanTasks()) {
                    totalBytesRewritten = Math.addExact(totalBytesRewritten, task.file().fileSizeInBytes());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close compaction groups", e);
        }
        if (groupCount == 0) {
            LOG.info("event=compact_skip table={} reason=no_rewrite_groups", table.name());
            return new CompactionSummary(0, 0, 0L, 0L, 0);
        }

        if (evolved && newDataFiles.size() > MAX_EVOLVED_OUTPUT_FILES) {
            throw new IllegalStateException("Iceberg evolved partition output exceeds its bounded commit inventory");
        }
        oldDeleteFiles = IcebergCompactionDeleteCoverage.covered(table, baseSnapshot, oldDataFiles, oldDeleteFiles);
        commitRewrite(table, baseSnapshot, oldDataFiles, oldDeleteFiles, newDataFiles, runId);

        long totalBytesProduced = newDataFiles.stream()
                .mapToLong(DataFile::fileSizeInBytes)
                .reduce(0L, Math::addExact);
        long bytesSaved = Math.subtractExact(totalBytesRewritten, totalBytesProduced);

        LOG.info("event=compact_done table={} groups={} targetFileSizeBytes={} filesCompacted={} filesProduced={} "
                        + "bytesRewritten={} bytesSaved={} deleteFilesRemoved={}",
                table.name(), groupCount, targetFileSizeBytes, oldDataFiles.size(), newDataFiles.size(),
                totalBytesRewritten, bytesSaved, oldDeleteFiles.size());

        return new CompactionSummary(
                oldDataFiles.size(), newDataFiles.size(),
                totalBytesRewritten, bytesSaved, oldDeleteFiles.size());
    }

    /**
     * Counts the same live data-file inventory as the unfiltered SDK scan, without
     * constructing FileScanTasks or building a duplicate delete index. The actual
     * rewrite still lets the SDK plan tasks and determine delete applicability.
     */
    static int countSourceFiles(Table table, Snapshot snapshot) {
        int count = 0;
        // DataTableScan's ManifestGroup also deduplicates the selected data manifests.
        var manifests = new HashSet<>(snapshot.dataManifests(table.io()));
        for (var manifest : manifests) {
            if (!manifest.hasAddedFiles() && !manifest.hasExistingFiles()) continue;
            try (var files = ManifestFiles.readPaths(manifest, table.io(), table.specs())) {
                for (String ignored : files) {
                    count = Math.incrementExact(count);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to count compaction source files", e);
            }
        }
        return count;
    }

    /**
     * Refuses a scope the official commit cannot absorb, before any staging output exists.
     *
     * @param sourceFileCount immutable snapshot source files
     * @throws IllegalArgumentException when the scope exceeds the measured single-commit ceiling
     */
    static void requireWithinCommitCeiling(int sourceFileCount) {
        if (sourceFileCount > MAX_COMPACTION_SOURCE_FILES) {
            throw new IllegalArgumentException("Compaction scope of " + sourceFileCount
                    + " source files exceeds the measured single-commit ceiling of "
                    + MAX_COMPACTION_SOURCE_FILES
                    + "; the official Iceberg commit has no bounded form for this scope");
        }
    }

    /** Plans against the supplied immutable snapshot without reading data files or creating output. */
    public static boolean requiresRewrite(Table table) {
        var snapshot = table.currentSnapshot();
        if (snapshot == null) return false;
        try (var groups = rewriteGroups(table, snapshot.snapshotId(), configuredTarget(table))) {
            return groups.iterator().hasNext();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to plan compaction groups", e);
        }
    }

    /** Same Iceberg table setting and fallback used by the official BinPack planner. */
    /** Official table-level target shared by local and distributed SDK maintenance. */
    public static long configuredTarget(Table table) {
        return PropertyUtil.propertyAsLong(table.properties(),
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, DEFAULT_TARGET_FILE_SIZE_BYTES);
    }

    private record RewriteOutput(long targetBytes, FileFormat format, String stagedPathPrefix,
            boolean ordinaryEquality) {}

    private static CloseableIterable<RewriteFileGroup> rewriteGroups(Table table, long snapshot, long targetBytes) {
        var planner = new BinPackRewriteFilePlanner(table, org.apache.iceberg.expressions.Expressions.alwaysTrue(),
                snapshot, false);
        planner.init(Map.of(
                BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD, "1",
                BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, Long.toString(targetBytes)));
        return planner.plan().groups();
    }

    private static boolean isMergeableGroup(Table table, RewriteFileGroup group) {
        List<FileScanTask> tasks = group.fileScanTasks();
        if (tasks.isEmpty()) {
            return false;
        }
        int specId = group.outputSpecId();
        Object partition = tasks.get(0).file().partition();
        for (FileScanTask task : tasks) {
            if (task.spec().specId() != specId) {
                return false;
            }
            if (!task.file().partition().equals(partition)) {
                return false;
            }
        }
        return true;
    }

    private static void rewriteGroup(Table table, List<FileScanTask> tasks, RewriteOutput output,
            Set<DataFile> oldDataFiles, Set<DeleteFile> oldDeleteFiles, Set<DataFile> newDataFiles) {
        if (isStreamingGroup(table, tasks)) {
            rewriteStreamingGroup(table, tasks, output, oldDataFiles, oldDeleteFiles, newDataFiles);
            return;
        }
        Schema schema = table.schema();
        List<Record> rows = new ArrayList<>();
        long surviving = 0;
        for (FileScanTask task : tasks) {
            requireOrdinaryEquality(task, output);
            var transfer = IcebergCompactionRows.readExactDeleteEffect(table, task, rows::add, () -> {});
            surviving = Math.addExact(surviving, transfer.survivingRows());
            oldDataFiles.add(task.file());
            task.deletes().forEach(oldDeleteFiles::add);
        }
        if (rows.isEmpty()) {
            return;
        }
        SortOrder order = table.sortOrder() == null ? SortOrder.unsorted() : table.sortOrder();
        sortBySortOrder(rows, order, schema);
        FileScanTask sample = tasks.get(0);
        var files = writeDataFiles(table, schema, sample.spec(),
                sample.file().partition(), rows, order, output);
        IcebergCompactionRows.requireFinalizedRows(files, surviving);
        newDataFiles.addAll(files);
    }

    /** Whole supported unsorted files need no row buffering, including with position deletes. */
    private static boolean isStreamingGroup(Table table, List<FileScanTask> tasks) {
        return (table.sortOrder() == null || table.sortOrder().isUnsorted())
                && tasks.stream().allMatch(task -> IcebergDataFileReader.supports(task.file().format())
                        && task.start() == 0 && task.length() == task.file().fileSizeInBytes());
    }

    /** Keeps one rolling SDK writer and no whole-group row list. The existing REPLACE decision is unchanged. */
    private static void rewriteStreamingGroup(Table table, List<FileScanTask> tasks, RewriteOutput policy,
            Set<DataFile> oldDataFiles, Set<DeleteFile> oldDeleteFiles, Set<DataFile> newDataFiles) {
        var sample = tasks.get(0);
        var schema = table.schema();
        try (var output = new IcebergRollingDataFiles(table, schema, sample.spec(), sample.file().partition(),
                policy.targetBytes(), SortOrder.unsorted(), policy.stagedPathPrefix(), policy.format())) {
            long surviving = 0;
            for (var task : tasks) {
                requireOrdinaryEquality(task, policy);
                var transfer = IcebergCompactionRows.readExactDeleteEffect(table, task, output::write, () -> {});
                surviving = Math.addExact(surviving, transfer.survivingRows());
                oldDataFiles.add(task.file());
                oldDeleteFiles.addAll(task.deletes());
            }
            var files = output.finish();
            IcebergCompactionRows.requireFinalizedRows(files, surviving);
            newDataFiles.addAll(files);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to finish streamed compacted data files", failure);
        }
    }

    private static void requireOrdinaryEquality(FileScanTask task, RewriteOutput policy) {
        if (!policy.ordinaryEquality() && task.deletes().stream()
                .anyMatch(file -> file.content() == FileContent.EQUALITY_DELETES)) {
            throw new UnsupportedOperationException(
                    "Retained Iceberg compaction has no qualified equality-delete stage");
        }
    }

    /**
     * Sorts records according to the table's sort order. If the table has no
     * sort order defined (unsorted), records are written in their original order.
     */
    public static void sortBySortOrder(List<Record> records,
                                        org.apache.iceberg.SortOrder sortOrder,
                                        Schema schema) {
        if (sortOrder == null || sortOrder.isUnsorted() || records.size() <= 1) {
            return;
        }
        // The official comparator owns transformations, nested source IDs, direction and null order.
        // Generic records use Java-facing date/time types; the SDK wrappers expose their internal values.
        var comparator = SortOrderComparators.forSchema(schema, sortOrder);
        var left = new InternalRecordWrapper(schema.asStruct());
        var right = new InternalRecordWrapper(schema.asStruct());
        records.sort((first, second) -> comparator.compare(left.wrap(first), right.wrap(second)));
    }

    /** Retain the SDK's position bitmap and read only the DV range belonging to this data file. */
    static LongPredicate deletedPositions(Table table, FileScanTask task) {
        return IcebergPositionDeletes.load(table, task)::isDeleted;
    }

    static Set<Long> collectExactPositionDeletes(Table table, FileScanTask task) {
        Set<Long> positions = new HashSet<>();
        for (DeleteFile file : task.deletes()) {
            readPositionDeletePositions(table, file, task.file().path().toString(), positions);
        }
        return positions;
    }

    private static void readPositionDeletePositions(
            Table table, DeleteFile deleteFile, String dataFilePath,
            Set<Long> positions) {
        long count = 0;
        try (CloseableIterable<Record> reader = Parquet
                .read(table.io().newInputFile(deleteFile.path().toString()))
                .project(POS_DELETE_SCHEMA)
                .createReaderFunc(fs -> GenericParquetReaders.buildReader(
                        POS_DELETE_SCHEMA, fs))
                .build()) {

            for (Record record : reader) {
                // Position delete records: field 0 = file_path, field 1 = pos
                Object pathObj = record.get(0, Object.class);
                Object posObj = record.get(1, Object.class);
                if (++count > deleteFile.recordCount() || pathObj == null
                        || !(posObj instanceof Long position) || position < 0) {
                    throw new IllegalStateException("Position-delete record lacks complete row evidence");
                }
                if (pathObj.toString().equals(dataFilePath)) {
                    positions.add(position);
                }
            }
            if (count != deleteFile.recordCount()) {
                throw new IllegalStateException("Position-delete record count differs from exact file evidence");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Failed to read position delete file: " + deleteFile.path(), e);
        }
    }

    static void forEachSurvivingRow(Table table, Schema schema, FileScanTask task,
            LongPredicate deletedPositions, ObjLongConsumer<Record> consumer) {
        scanSurvivingRows(table, schema, task, deletedPositions, consumer, false);
    }

    static long scanSurvivingRows(Table table, Schema schema, FileScanTask task,
            LongPredicate deletedPositions, ObjLongConsumer<Record> consumer, boolean exact) {
        return IcebergCompactionRows.scan(table, schema, task, deletedPositions, consumer, exact, () -> {});
    }

    /** Streams the arranged rows into the actual target-sized SDK output files. */
    private static List<DataFile> writeDataFiles(
            Table table, Schema schema, PartitionSpec spec,
            org.apache.iceberg.StructLike partition, List<Record> rows,
            SortOrder order, RewriteOutput policy) {
        try (var output = new IcebergRollingDataFiles(table, schema, spec, partition, policy.targetBytes(), order,
                policy.stagedPathPrefix(), policy.format())) {
            for (Record row : rows) {
                output.write(row);
            }
            return output.finish();
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to write compacted data files", failure);
        }
    }

    private static void commitRewrite(
            Table table,
            Snapshot base,
            Set<DataFile> oldDataFiles,
            Set<DeleteFile> oldDeleteFiles,
            Set<DataFile> newDataFiles, UUID runId) {
        RewriteFiles rewrite = table.newRewrite();
        if (runId != null) rewrite.set(COMPACTION_RUN, runId.toString());
        // Keep deletes committed after planning applicable to rewritten rows.
        rewrite.validateFromSnapshot(base.snapshotId()).dataSequenceNumber(base.sequenceNumber());
        rewrite.rewriteFiles(oldDataFiles, oldDeleteFiles, newDataFiles, Set.of());
        rewrite.commit();
    }

    /**
     * Summary of a compaction operation.
     *
     * @param filesCompacted     number of data files rewritten (had associated deletes)
     * @param filesProduced      number of new clean data files written
     * @param bytesRewritten     total bytes of original data files that were rewritten
     * @param bytesSaved         bytes saved (rewritten minus produced); negative if new files are larger
     * @param deleteFilesRemoved number of delete files (DVs + position deletes) removed
     */
    public record CompactionSummary(
            long filesCompacted,
            long filesProduced,
            long bytesRewritten,
            long bytesSaved,
            long deleteFilesRemoved
    ) {}
}
