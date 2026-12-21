package org.pangrova.connector.iceberg.write;

import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.util.StructLikeWrapper;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Format-local bounded candidate grouping for whole, unsorted plain Parquet/ORC files without row deletes.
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
            IcebergCompactionGroupCodec.Encoded metadata, String partitionFingerprint) {}

    private static String partitionFingerprint(FileScanTask task) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-iceberg-compaction-partition-v1",
            Integer.toString(task.spec().specId()),
            task.file().partition().toString()
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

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
        Objects.requireNonNull(receiver, "receiver");
        try (var cursor = openCursor(table, snapshot, limits, window, maxGroupWireBytes, () -> {})) {
            for (var group = cursor.next(() -> {}); group.isPresent(); group = cursor.next(() -> {})) {
                receiver.accept(group.orElseThrow());
            }
            return cursor.summary();
        }
    }

    /** One original SDK scan and canonical sort, followed by a resumable bounded group traversal. */
    static GroupCursor openCursor(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, int maxGroupWireBytes, Runnable checkpoint) throws IOException {
        return openCursor(table, snapshot, limits, window, maxGroupWireBytes, checkpoint,
                IcebergCompactionOrder.UNSORTED);
    }

    static GroupCursor openCursor(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, int maxGroupWireBytes, Runnable checkpoint, IcebergCompactionOrder order)
            throws IOException {
        return openCursor(table, snapshot, limits, window, maxGroupWireBytes, checkpoint, order, false);
    }

    static GroupCursor openCursor(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, int maxGroupWireBytes, Runnable checkpoint, IcebergCompactionOrder order,
            boolean deleteAware) throws IOException {
        Objects.requireNonNull(table, "table");
        order.requireTable(table);
        if (deleteAware && order.sorted()) throw new IllegalArgumentException("Delete-aware sorting is not qualified");
        if (table.currentSnapshot() == null || table.currentSnapshot().snapshotId() != snapshot) {
            throw new IllegalArgumentException("Iceberg compaction planning requires its original snapshot");
        }
        var ready = new ArrayDeque<Group>();
        var planner = new PartitionWindows(table, snapshot, limits, window, maxGroupWireBytes, ready::addLast, order,
                deleteAware);
        var ordered = new IcebergCompactionOrderedTasks(window, table.location());
        IcebergCompactionOrderedTasks.Cursor source = null;
        try {
            checkpoint.run();
            try (var tasks = IcebergManifestExecution.planFiles(
                    table.newScan().useSnapshot(snapshot))) {
                for (var task : tasks) {
                    checkpoint.run();
                    byte[] wire = planner.prepare(task);
                    if (wire != null) {
                        ordered.add(task, wire);
                    }
                }
            }
            checkpoint.run();
            source = ordered.openCursor();
            checkpoint.run();
            return new GroupCursor(ordered, source, planner, ready);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                if (source != null) source.close();
                ordered.close();
            } catch (IOException | RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Drains emitted groups before reading another ordered task. One input can
     * evict several buffers, but the queue is limited to that single bounded
     * active window; it can never accumulate a table-wide set of groups.
     */
    static final class GroupCursor implements AutoCloseable {
        private final IcebergCompactionOrderedTasks ordered;
        private IcebergCompactionOrderedTasks.Cursor source;
        private final PartitionWindows planner;
        private final ArrayDeque<Group> ready;
        private boolean exhausted;
        private boolean complete;

        GroupCursor(IcebergCompactionOrderedTasks ordered, IcebergCompactionOrderedTasks.Cursor source,
                PartitionWindows planner, ArrayDeque<Group> ready) {
            this.ordered = ordered;
            this.source = source;
            this.planner = planner;
            this.ready = ready;
        }

        Optional<Group> next(Runnable checkpoint) throws IOException {
            if (source == null) throw new IllegalStateException("Iceberg compaction group cursor is closed");
            while (ready.isEmpty()) {
                checkpoint.run();
                if (!exhausted) {
                    if (planner.deleteAware) {
                        var wire = source.nextWire();
                        if (wire.isPresent()) {
                            planner.addDeleteAware(wire.orElseThrow());
                            continue;
                        }
                    } else {
                        var task = source.next();
                        if (task.isPresent()) {
                            var descriptor = task.orElseThrow();
                            planner.addEligible(descriptor.task(), descriptor.framedBytes());
                            continue;
                        }
                    }
                    exhausted = true;
                }
                if (!planner.finishOne()) {
                    complete = true;
                    return Optional.empty();
                }
            }
            checkpoint.run();
            return Optional.of(ready.removeFirst());
        }

        Summary summary() {
            if (!complete) throw new IllegalStateException("Original Iceberg group traversal is incomplete");
            return planner.summary();
        }

        @Override
        public void close() throws IOException {
            if (source != null) {
                source.close();
                source = null;
            }
            ordered.close();
            ready.clear();
        }
    }

    /** Consumes the official scan's iterator, retaining only the configured active group windows. */
    static Summary group(Table table, long snapshot, IcebergCompactionDataStage.Limits limits,
            Window window, Iterable<FileScanTask> tasks, Receiver receiver) throws IOException {
        Objects.requireNonNull(limits, "stage limits");
        Objects.requireNonNull(window, "planning window");
        Objects.requireNonNull(receiver, "receiver");
        var planner = new PartitionWindows(table, snapshot, limits, window,
                IcebergCompactionGroupCodec.MAX_WIRE_BYTES, receiver, IcebergCompactionOrder.UNSORTED, false);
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
        private final IcebergCompactionOrder order;
        private final boolean deleteAware;
        private final int headerBytes;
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
                Window window, int maxGroupWireBytes, Receiver receiver, IcebergCompactionOrder order,
                boolean deleteAware) {
            int header = IcebergCompactionGroupCodec.headerBytes(order);
            if (maxGroupWireBytes <= header + Integer.BYTES
                    || window.metadataBytes() <= header + Integer.BYTES
                    || maxGroupWireBytes > IcebergCompactionGroupCodec.MAX_WIRE_BYTES) {
                throw new IllegalArgumentException("Invalid individual Iceberg compaction group wire budget");
            }
            this.table = table;
            this.snapshot = snapshot;
            this.limits = limits;
            this.window = window;
            this.maxGroupWireBytes = maxGroupWireBytes;
            this.order = order;
            this.deleteAware = deleteAware;
            this.headerBytes = header;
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

        byte[] prepare(FileScanTask task) throws IOException {
            scanned++;
            if (deleteAware) {
                if (task.deletes().isEmpty()) {
                    other++;
                    return null;
                }
                // One whole original delete-bearing data file per initial private
                // group keeps its file and delete attachment census independently bounded.
                var selection = IcebergCompactionDeleteInputs.verify(table, snapshot, List.of(task), limits);
                var encoded = IcebergCompactionGroupCodec.encodeDeleteAware(table, snapshot, List.of(task), limits);
                var wire = encoded.bytes();
                if (selection.objects().size() > window.files()
                        || wire.length > Math.min(window.metadataBytes(), maxGroupWireBytes)) {
                    throw new IOException("Iceberg original delete-aware group exceeds its exact metadata budget");
                }
                return wire;
            }
            long bytes = task.file().fileSizeInBytes();
            if (bytes >= smallFileThreshold || !IcebergCompactionDataStage.isPlainFile(task, table.spec().specId())
                    || !schema.matches(task)) {
                other++;
                return null;
            }
            byte[] wire = IcebergCompactionGroupCodec.orderedTaskWire(task);
            if (bytes > limits.maxInputBytes() || wire == null || limits.maxInputFiles() < 2
                    || (long) wire.length + Integer.BYTES + headerBytes
                            > Math.min(window.metadataBytes(), maxGroupWireBytes)) {
                deferred++;
                return null;
            }
            return wire;
        }

        void addDeleteAware(byte[] wire) throws IOException {
            String digest = Sha256Digests.sha256Hex(wire);
            var decoded = IcebergCompactionGroupCodec.decodeDeleteAwareInput(table, snapshot, wire, digest, limits);
            var selection = IcebergCompactionDeleteInputs.verify(table, snapshot, decoded.tasks(), limits);
            var task = decoded.tasks().get(0);
            receiver.accept(new Group(selection.objects().size(), selection.uniqueInputBytes(),
                    selection.physicalRows(), new IcebergCompactionGroupCodec.Encoded(wire, digest),
                    partitionFingerprint(task)));
            selected++;
            groups++;
            peakPartitions = Math.max(peakPartitions, 1);
            peakFiles = Math.max(peakFiles, selection.objects().size());
            peakMetadataBytes = Math.max(peakMetadataBytes, wire.length);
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
            long bytesToAdd = taskBytes + (buffer == null ? headerBytes : 0L);
            while (files == window.files() || metadataBytes > window.metadataBytes() - bytesToAdd
                    || (buffer == null && pending.size() == window.partitions())) {
                evict();
                // In an access-ordered window, eviction can also remove the target partition.
                buffer = pending.get(key);
                bytesToAdd = taskBytes + (buffer == null ? headerBytes : 0L);
            }
            if (buffer == null) {
                buffer = new Buffer(headerBytes);
                pending.put(key, buffer);
                metadataBytes += headerBytes;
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
            var encoded = IcebergCompactionGroupCodec.encode(table, snapshot, buffer.tasks, limits, order);
            // The production cursor has already decoded these original SDK tasks
            // from the canonical ordering wire. Preserve that same partition scope
            // without decoding the finished group a second time.
            receiver.accept(new Group(buffer.tasks.size(), buffer.inputBytes, buffer.rows, encoded,
                    partitionFingerprint(buffer.tasks.get(0))));
            selected += buffer.tasks.size();
            groups++;
        }

        boolean finishOne() throws IOException {
            if (pending.isEmpty()) return false;
            evict();
            return true;
        }

        Summary finish() throws IOException {
            while (finishOne()) {
                // Flush the existing bounded partition windows.
            }
            return summary();
        }

        Summary summary() {
            return new Summary(scanned, selected, deferred, other, groups,
                    peakPartitions, peakFiles, peakMetadataBytes);
        }
    }

    private static final class Buffer {
        private final List<FileScanTask> tasks = new ArrayList<>();
        private long inputBytes;
        private long rows;
        private int wireBytes;

        Buffer(int headerBytes) {
            this.wireBytes = headerBytes;
        }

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
