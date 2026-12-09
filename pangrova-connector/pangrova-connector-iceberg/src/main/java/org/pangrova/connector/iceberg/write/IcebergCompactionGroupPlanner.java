package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.common.api.annotation.Internal;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;

/**
 * Format-local bounded candidate grouping for whole, unsorted Parquet files without row deletes.
 * The SDK supplies snapshot metadata; this planner neither opens data files nor publishes a rewrite.
 * Deferred files are counted, not claimed as completed by this restricted planning path.
 * The window bounds pending SDK task count, active partitions, and framed metadata size;
 * the SDK scan's own metadata working set and one synchronous emission are separate allocations.
 * The official SDK scan selects live files and delete applicability. Compactable descriptors
 * are ordered by partition and exact URI in a bounded local sort, so pages can be reconstructed
 * independently of the SDK's parallel manifest arrival order.
 */
@Internal
public final class IcebergCompactionGroupPlanner {
    private IcebergCompactionGroupPlanner() {}

    /** Group/window bounds plus the finite total encoded ordering input and invocation scratch. */
    public record Window(int partitions, int files, long metadataBytes, long maxSortInputBytes, Path scratch) {
        private static final long DEFAULT_ORDERED_INPUT_BYTES = 512L * 1024 * 1024;

        /** The normal maintenance route uses invocation-private local scratch. */
        public Window(int partitions, int files, long metadataBytes) {
            this(partitions, files, metadataBytes, DEFAULT_ORDERED_INPUT_BYTES,
                    Path.of(System.getProperty("java.io.tmpdir")));
        }

        public Window {
            Objects.requireNonNull(scratch, "compaction ordering scratch");
            if (partitions < 1 || files < 2
                    || metadataBytes <= IcebergCompactionGroupCodec.HEADER_BYTES + Integer.BYTES
                    || maxSortInputBytes < IcebergCompactionOrderedTasks.HEADER_RESERVE_BYTES) {
                throw new IllegalArgumentException("Invalid Iceberg compaction planning window");
            }
        }
    }

    /** One format-local candidate, ready for a downstream owner to independently admit and execute. */
    public record Group(int inputFiles, long inputBytes, long inputRows,
            IcebergCompactionGroupCodec.Encoded metadata) {}

    /** Exact outcome of the scan and high-water marks of this planner's own buffers. */
    public record Summary(long scannedFiles, long selectedFiles, long eligibleButDeferredFiles,
            long otherFiles, long groups, int peakPartitions, int peakFiles, long peakMetadataBytes) {}

    @FunctionalInterface
    public interface Receiver {
        /** Consumes one finalized candidate synchronously; no output queue is owned by the planner. */
        void accept(Group group) throws IOException;
    }

    /**
     * Plans small-file groups at the caller's pinned immutable snapshot.
     * The receiver must consume each candidate without mutating this snapshot and independently
     * admit its source membership before execution. No committed cursor or global completion proof
     * is produced here.
     */
    public static Summary plan(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, Receiver receiver) throws IOException {
        return plan(table, snapshot, limits, window, IcebergCompactionGroupCodec.MAX_WIRE_BYTES, receiver);
    }

    /** Independently bounds one encoded group while retaining the configured ordering window. */
    static Summary plan(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, int maxGroupWireBytes, Receiver receiver) throws IOException {
        Objects.requireNonNull(table, "table");
        if (table.currentSnapshot() == null || table.currentSnapshot().snapshotId() != snapshot
                || (table.sortOrder() != null && !table.sortOrder().isUnsorted())) {
            throw new IllegalArgumentException(
                    "Iceberg plain compaction planning requires its original unsorted snapshot");
        }
        var planner = new PartitionWindows(table, snapshot, limits, window, maxGroupWireBytes, receiver);
        try (var ordered = new IcebergCompactionOrderedTasks(window, table.location())) {
            try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
                for (var task : tasks) {
                    byte[] wire = planner.prepare(task);
                    if (wire != null) {
                        ordered.add(task, wire);
                    }
                }
            }
            ordered.visit(planner::addEligible);
            return planner.finish();
        }
    }

    /** Consumes the official scan's iterator, retaining only the configured active group windows. */
    static Summary group(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, Iterable<FileScanTask> tasks, Receiver receiver) throws IOException {
        Objects.requireNonNull(limits, "stage limits");
        Objects.requireNonNull(window, "planning window");
        Objects.requireNonNull(receiver, "receiver");
        var planner = new PartitionWindows(table, snapshot, limits, window,
                IcebergCompactionGroupCodec.MAX_WIRE_BYTES, receiver);
        for (var task : tasks) {
            planner.add(task);
        }
        return planner.finish();
    }

    private static final class PartitionWindows {
        private final Table table;
        private final long snapshot;
        private final IcebergCompactionDataStage.Limits limits;
        private final Window window;
        private final int maxGroupWireBytes;
        private final Receiver receiver;
        private final IcebergCompactionGroupCodec.SourceSchema schema;
        private final long smallFileThreshold;
        private final LinkedHashMap<StructLikeWrapper, Buffer> pending = new LinkedHashMap<>(16, 0.75f, true);
        private long scanned;
        private long selected;
        private long deferred;
        private long other;
        private long groups;
        private int files;
        private long metadataBytes;
        private int peakPartitions;
        private int peakFiles;
        private long peakMetadataBytes;

        PartitionWindows(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
                Window window, int maxGroupWireBytes, Receiver receiver) {
            if (maxGroupWireBytes <= IcebergCompactionGroupCodec.HEADER_BYTES + Integer.BYTES
                    || maxGroupWireBytes > IcebergCompactionGroupCodec.MAX_WIRE_BYTES) {
                throw new IllegalArgumentException("Invalid individual Iceberg compaction group wire budget");
            }
            this.table = table;
            this.snapshot = snapshot;
            this.limits = limits;
            this.window = window;
            this.maxGroupWireBytes = maxGroupWireBytes;
            this.receiver = receiver;
            this.schema = IcebergCompactionGroupCodec.SourceSchema.from(table);
            this.smallFileThreshold = (long) (limits.targetFileBytes()
                    * SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO);
        }

        void add(FileScanTask task) throws IOException {
            byte[] wire = prepare(task);
            if (wire != null) {
                addEligible(task, Integer.BYTES + wire.length);
            }
        }

        byte[] prepare(FileScanTask task) {
            scanned++;
            long bytes = task.file().fileSizeInBytes();
            if (bytes >= smallFileThreshold || !IcebergCompactionDataStage.isPlainFile(task, table.spec().specId())
                    || !schema.matches(task)) {
                other++;
                return null;
            }
            byte[] wire = IcebergCompactionGroupCodec.orderedTaskWire(task);
            if (bytes > limits.maxInputBytes() || wire == null || limits.maxInputFiles() < 2
                    || (long) wire.length + Integer.BYTES + IcebergCompactionGroupCodec.HEADER_BYTES
                            > Math.min(window.metadataBytes(), maxGroupWireBytes)) {
                deferred++;
                return null;
            }
            return wire;
        }

        void addEligible(FileScanTask task, int taskBytes) throws IOException {
            long bytes = task.file().fileSizeInBytes();
            var key = StructLikeWrapper.forType(table.spec().partitionType()).set(task.file().partition());
            Buffer buffer = acquire(key, bytes, taskBytes);
            buffer.add(task, bytes, taskBytes);
            files++;
            metadataBytes += taskBytes;
            peakPartitions = Math.max(peakPartitions, pending.size());
            peakFiles = Math.max(peakFiles, files);
            peakMetadataBytes = Math.max(peakMetadataBytes, metadataBytes);
            if (buffer.tasks.size() == limits.maxInputFiles()) {
                pending.remove(key);
                emit(buffer);
            }
        }

        private Buffer acquire(StructLikeWrapper key, long bytes, int taskBytes) throws IOException {
            Buffer buffer = pending.get(key);
            if (buffer != null && !buffer.fits(bytes, taskBytes, limits, maxGroupWireBytes)) {
                pending.remove(key);
                emit(buffer);
                buffer = null;
            }
            long bytesToAdd = taskBytes + (buffer == null ? IcebergCompactionGroupCodec.HEADER_BYTES : 0L);
            while (files == window.files() || metadataBytes > window.metadataBytes() - bytesToAdd
                    || (buffer == null && pending.size() == window.partitions())) {
                evict();
                // In an access-ordered window, eviction can also remove the target partition.
                buffer = pending.get(key);
                bytesToAdd = taskBytes + (buffer == null ? IcebergCompactionGroupCodec.HEADER_BYTES : 0L);
            }
            if (buffer == null) {
                buffer = new Buffer();
                pending.put(key, buffer);
                metadataBytes += IcebergCompactionGroupCodec.HEADER_BYTES;
            }
            return buffer;
        }

        private void evict() throws IOException {
            Iterator<Buffer> values = pending.values().iterator();
            Buffer buffer = values.next();
            values.remove();
            emit(buffer);
        }

        private void emit(Buffer buffer) throws IOException {
            files -= buffer.tasks.size();
            metadataBytes -= buffer.wireBytes;
            if (buffer.tasks.size() < 2) {
                deferred += buffer.tasks.size();
                return;
            }
            var encoded = IcebergCompactionGroupCodec.encode(table, snapshot, buffer.tasks, limits);
            receiver.accept(new Group(buffer.tasks.size(), buffer.inputBytes, buffer.rows, encoded));
            selected += buffer.tasks.size();
            groups++;
        }

        Summary finish() throws IOException {
            while (!pending.isEmpty()) {
                evict();
            }
            return new Summary(scanned, selected, deferred, other, groups,
                    peakPartitions, peakFiles, peakMetadataBytes);
        }
    }

    private static final class Buffer {
        private final List<FileScanTask> tasks = new ArrayList<>();
        private long inputBytes;
        private long rows;
        private int wireBytes = IcebergCompactionGroupCodec.HEADER_BYTES;

        boolean fits(long bytes, int taskBytes, IcebergCompactionDataStage.Limits limits, int maxGroupWireBytes) {
            return tasks.size() < limits.maxInputFiles() && inputBytes <= limits.maxInputBytes() - bytes
                    && wireBytes <= maxGroupWireBytes - taskBytes;
        }

        void add(FileScanTask task, long bytes, int taskBytes) {
            tasks.add(task);
            inputBytes = Math.addExact(inputBytes, bytes);
            rows = Math.addExact(rows, task.file().recordCount());
            wireBytes += taskBytes;
        }
    }
}
