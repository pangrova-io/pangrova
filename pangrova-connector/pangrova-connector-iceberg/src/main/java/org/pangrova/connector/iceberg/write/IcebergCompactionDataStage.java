package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;

/** Streams one host-verified original compaction group, without publishing a snapshot. */
@Internal
public final class IcebergCompactionDataStage implements AutoCloseable {
    private final Table table;
    private final long sourceSnapshot;
    private final List<FileScanTask> input;
    private final UUID attempt;
    private final Limits limits;
    private final Runnable discardUnsubmitted;
    private volatile boolean cancellationRequested;
    private boolean started;
    private boolean closing;
    private boolean failed;
    private IcebergRollingDataFiles output;
    private IcebergCompactionArrowRows sortedRows;

    /** Independent bounds for one privately admitted data group, without a catalog commit. */
    public record Limits(int maxInputFiles, long maxInputBytes, int maxOutputFiles, long maxOutputBytes,
            long targetFileBytes) {
        public Limits {
            if (maxInputFiles <= 0 || maxInputBytes <= 0 || maxOutputFiles <= 0
                    || maxOutputBytes <= 0 || targetFileBytes <= 0 || targetFileBytes > maxOutputBytes) {
                throw new IllegalArgumentException("Invalid Iceberg compaction data stage limits");
            }
        }

        /** Intersects the configured SDK stage policy and the original Worker admission. */
        Limits forAdmission(CompactionPlan.Budget budget) {
            long outputBytes = Math.min(maxOutputBytes, budget.maxOutputBytesPerGroup());
            // The target remains a soft rolling threshold, never larger than
            // the actual admitted hard output byte budget.
            long target = Math.min(targetFileBytes, outputBytes);
            long estimatedFiles = budget.maxWorkingSetBytesPerGroup() / target;
            int inputFiles = (int) Math.min(Math.min(maxInputFiles, budget.maxInputFilesPerGroup()), estimatedFiles);
            if (inputFiles == 0) {
                throw new IllegalArgumentException("Iceberg compaction working budget cannot hold its target file");
            }
            long inputBytes = Math.min(Math.min(maxInputBytes, budget.maxInputBytesPerGroup()),
                    budget.maxWorkingSetBytesPerGroup());
            return new Limits(inputFiles, inputBytes, Math.min(maxOutputFiles, budget.maxOutputFilesPerGroup()),
                    outputBytes, target);
        }
    }

    /** Detached SDK data-file evidence, not a durable provider receipt or proof of resource exit. */
    public record Result(long inputRows, List<DataFile> files) {
        public Result {
            files = files.stream().map(DataFile::copy).toList();
        }

        @Override
        public List<DataFile> files() {
            return files.stream().map(DataFile::copy).toList();
        }
    }

    /**
     * Holds one bounded group of exact SDK tasks previously verified by the host against its accepted
     * source snapshot, without creating SDK or provider resources. The host owns original task
     * membership and the exact FileIO authority. This owner must be closed before the host joins
     * the borrowed FileIO and may establish real exit evidence.
     *
     * @param table immutable source table and its stage-scoped FileIO
     * @param sourceSnapshot the original admitted snapshot
     * @param tasks actual full-file SDK tasks in one admitted group
     * @param attempt the original Worker attempt
     * @param limits admitted input and output limits; the target file size is a soft SDK threshold
     * @param discardUnsubmitted stops any unfinished stage drafts from being submitted during encoder close
     */
    public IcebergCompactionDataStage(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            UUID attempt, Limits limits, Runnable discardUnsubmitted) {
        this.table = Objects.requireNonNull(table, "original table");
        this.sourceSnapshot = sourceSnapshot;
        this.attempt = Objects.requireNonNull(attempt, "original compaction attempt");
        this.limits = Objects.requireNonNull(limits, "admitted stage limits");
        this.discardUnsubmitted = Objects.requireNonNull(discardUnsubmitted, "stage draft discard");
        if (tasks.isEmpty() || tasks.size() > limits.maxInputFiles()) {
            throw new IllegalArgumentException("Iceberg data stage exceeds its admitted input files");
        }
        this.input = List.copyOf(tasks);
    }

    /**
     * Executes once, returning only finalized SDK data-file descriptors. No scan planning, table
     * refresh, source-file removal or snapshot publication takes place.
     * @param requireActive the original Worker active callback
     * @return detached output descriptors, not physical exit evidence
     * @throws IOException SDK write failure; this same owner must still be closed
     */
    public synchronized Result execute(Runnable requireActive) throws IOException {
        var result = executeOrdinary(false, requireActive);
        return new Result(result.inputRows(), result.files());
    }

    /** Actual measured input and survivors, without conflating physical row count and logical removals. */
    record DeleteAwareResult(long inputRows, long survivingRows, List<DataFile> files) {
        DeleteAwareResult {
            files = files.stream().map(DataFile::copy).toList();
        }

        @Override public List<DataFile> files() { return files.stream().map(DataFile::copy).toList(); }
    }

    /** Private delete-aware writer, only used after the original attached objects have been admitted. */
    synchronized DeleteAwareResult executeDeleteAware(Runnable requireActive) throws IOException {
        return executeOrdinary(true, requireActive);
    }

    private DeleteAwareResult executeOrdinary(boolean deleteAware, Runnable requireActive) throws IOException {
        Objects.requireNonNull(requireActive, "active stage check");
        if (started || closing) throw new IllegalStateException("Iceberg stage has already started or closed");
        started = true;
        Runnable active = () -> checkpoint(requireActive);
        active.run();
        IcebergCompactionOrder.UNSORTED.requireTable(table);
        long expectedRows = deleteAware ? IcebergCompactionDeleteInputs.verify(table, sourceSnapshot, input, limits)
                .physicalRows() : verifyInput(table, sourceSnapshot, input, limits);
        active.run();
        var sample = input.get(0);
        output = new IcebergRollingDataFiles(table, table.schema(), table.spec(), sample.file().partition(),
                limits.targetFileBytes(), SortOrder.unsorted(), table.location() + "/data/compact-" + attempt + "-",
                IcebergCompactionOutputPolicy.configuredFormat(table),
                IcebergRollingDataFiles.OutputBudget.limited(limits.maxOutputFiles(), limits.maxOutputBytes(), active));
        try {
            long physical = 0;
            long surviving = 0;
            for (var task : input) {
                var transfer = deleteAware ? IcebergCompactionRows.readExactDeleteEffect(table, task, output::write,
                        active) : IcebergCompactionRows.transfer(table, task, ignored -> false, output, active);
                physical = Math.addExact(physical, transfer.physicalRows());
                surviving = Math.addExact(surviving, transfer.survivingRows());
            }
            var files = output.finish();
            IcebergCompactionRows.requireFinalizedRows(files, surviving);
            if (physical != expectedRows || surviving > physical || (!deleteAware && surviving != physical)) {
                throw new IllegalStateException("Iceberg stage does not cover the admitted input rows");
            }
            active.run();
            return new DeleteAwareResult(physical, surviving, files);
        } catch (IOException | RuntimeException | Error failure) {
            failed = true;
            discardOnFailure(discardUnsubmitted, failure);
            throw failure;
        }
    }

    /**
     * Private physical cohort for the original sorted plan. The outer host
     * must retain this stage on failure until its actual Native child is
     * joined; this is not a standalone qualification or publication path.
     */
    synchronized Result executeSorted(IcebergCompactionOrder order, NativeSortResources resources,
            Runnable requireActive) throws IOException {
        Objects.requireNonNull(resources, "Original Native sorting owner");
        Objects.requireNonNull(requireActive, "active stage check");
        if (started || closing) throw new IllegalStateException("Iceberg stage has already started or closed");
        if (!order.sorted()) throw new IllegalArgumentException("Iceberg sorted stage requires its original order");
        started = true;
        Runnable active = () -> checkpoint(requireActive);
        active.run();
        order.requireTable(table);
        long expectedRows = verifyPlainInput(table, sourceSnapshot, input, limits);
        var sort = table.sortOrder();
        var rows = new IcebergCompactionArrowRows(table, input, sort, expectedRows, resources.budget(), active);
        sortedRows = rows;
        var sample = input.get(0);
        var writer = new IcebergRollingDataFiles(table, table.schema(), table.spec(), sample.file().partition(),
                limits.targetFileBytes(), sort, table.location() + "/data/compact-" + attempt + "-",
                IcebergCompactionOutputPolicy.configuredFormat(table),
                IcebergRollingDataFiles.OutputBudget.limited(limits.maxOutputFiles(), limits.maxOutputBytes(), active));
        output = writer;
        try {
            // A joined Native call may invoke callbacks on a different thread. Borrow the stable local
            // resources; the enclosing synchronized stage alone owns its retained lifecycle references.
            resources.sort(rows.layout(), rows::next, batch -> rows.consume(batch, writer::writeSorted), active);
            rows.requireComplete();
            // Only a successfully joined Native call may release the SDK input.
            rows.close();
            sortedRows = null;
            var files = writer.finish();
            IcebergCompactionRows.requireFinalizedRows(files, expectedRows);
            active.run();
            return new Result(expectedRows, files);
        } catch (IOException | RuntimeException | Error failure) {
            failed = true;
            discardOnFailure(discardUnsubmitted, failure);
            throw failure;
        }
    }

    /** Metadata-only admission check shared by the immutable task codec and actual SDK owner. */
    static long verifyInput(Table table, long sourceSnapshot, List<FileScanTask> tasks, Limits limits) {
        IcebergCompactionOrder.UNSORTED.requireTable(table);
        return verifyPlainInput(table, sourceSnapshot, tasks, limits);
    }

    /** Metadata-only; physical stages independently retain the original execution qualification. */
    static long verifyPlainInput(Table table, long sourceSnapshot, List<FileScanTask> tasks, Limits limits) {
        if (table.currentSnapshot() == null || table.currentSnapshot().snapshotId() != sourceSnapshot
                || tasks.isEmpty() || tasks.size() > limits.maxInputFiles()) {
            throw new IllegalArgumentException("Iceberg data stage requires its admitted plain source group");
        }
        return preflight(table, tasks, limits);
    }

    private void checkpoint(Runnable requireActive) {
        if (cancellationRequested) throw new CancellationException("Iceberg compaction stage was cancelled");
        requireActive.run();
    }

    /** Requests cooperative cancellation; this is not evidence that the encoder has exited. */
    public void requestCancellation() {
        cancellationRequested = true;
    }

    /**
     * Joins the actual SDK writer, retaining its original reference after incomplete close.
     * The borrowed FileIO and its provider must still be joined by the outer stage owner.
     */
    @Override
    public synchronized void close() throws IOException {
        closing = true;
        // For sorted stages the outer Worker must already have joined Native.
        if (sortedRows != null) {
            sortedRows.close();
            sortedRows = null;
        }
        if (output != null) {
            if (failed) discardUnsubmitted.run();
            output.close();
            output = null;
        }
    }

    private static long preflight(Table table, List<FileScanTask> input, Limits limits) {
        var spec = table.spec();
        var partition = StructLikeWrapper.forType(spec.partitionType()).set(input.get(0).file().partition());
        Set<String> paths = new HashSet<>();
        long expectedRows = 0;
        long inputBytes = 0;
        for (var task : input) {
            var file = task.file();
            requirePlainFile(task, spec.specId());
            if (!partition.equals(StructLikeWrapper.forType(spec.partitionType()).set(file.partition()))
                    || !paths.add(file.path().toString())) {
                throw new IllegalArgumentException("Iceberg data stage requires one disjoint partition");
            }
            expectedRows = Math.addExact(expectedRows, file.recordCount());
            inputBytes = Math.addExact(inputBytes, file.fileSizeInBytes());
            if (inputBytes > limits.maxInputBytes()) {
                throw new IllegalArgumentException("Iceberg data stage exceeds its admitted input bytes");
            }
        }
        return expectedRows;
    }

    private static void requirePlainFile(FileScanTask task, int specId) {
        if (!isPlainFile(task, specId)) {
            throw new IllegalArgumentException("Iceberg data stage requires whole disjoint supported plain data files");
        }
    }

    static boolean isPlainFile(FileScanTask task, int specId) {
        return task.deletes().isEmpty() && isWholeFile(task, specId);
    }

    static boolean isWholeFile(FileScanTask task, int specId) {
        var file = task.file();
        return task.spec().specId() == specId && file.specId() == specId
                && IcebergDataFileReader.supports(file.format())
                && task.residual().op() == Expression.Operation.TRUE && task.start() == 0
                && task.length() == file.fileSizeInBytes() && file.fileSizeInBytes() > 0 && file.recordCount() >= 0;
    }

    private static void discardOnFailure(Runnable discardUnsubmitted, Throwable failure) {
        try {
            discardUnsubmitted.run();
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }
}
