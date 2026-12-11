package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ScanTaskParser;
import org.pangrova.common.text.Utf8Order;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

/**
 * Invocation-owned canonical order of SDK-selected compactable file tasks.
 * The official Iceberg scan decides live membership and delete applicability;
 * only its selected plain-file descriptors enter this bounded local sort.
 * The group window counts the encoded buffers, while the Hadoop sorter owns
 * its separately bounded working memory. This is not a durable plan store or
 * an object-store authority.
 */
final class IcebergCompactionOrderedTasks implements AutoCloseable {
    static final long HEADER_RESERVE_BYTES = 4096;
    private static final long FRAME_RESERVE_BYTES = 64;
    private static final int SORT_MEMORY_MAX_BYTES = 8 * 1024 * 1024;
    private static final int SORT_MEMORY_MIN_BYTES = 64 * 1024;

    private record Entry(String key, byte[] wire) {}

    record OrderedTask(FileScanTask task, int framedBytes) {}

    private final IcebergCompactionGroupPlanner.Window window;
    private final String tableLocation;
    private final Configuration conf = new Configuration(false);
    private final List<Entry> buffered = new ArrayList<>();
    private long bufferedBytes;
    private long totalBytes = HEADER_RESERVE_BYTES;
    private Path directory;
    private SequenceFile.Writer writer;
    private boolean visited;

    IcebergCompactionOrderedTasks(IcebergCompactionGroupPlanner.Window window, String tableLocation) {
        this.window = window;
        this.tableLocation = tableLocation;
        conf.set("io.serializations", "org.apache.hadoop.io.serializer.WritableSerialization");
        conf.set("fs.defaultFS", "file:///");
    }

    void add(FileScanTask task, byte[] wire) throws IOException {
        if (visited) {
            throw new IllegalStateException("Iceberg compactable task order has already been consumed");
        }
        String partition = task.spec().partitionToPath(task.file().partition());
        // A canonical partition prefix keeps each actual partition's inputs
        // together; the exact file URI breaks all partition-key ties.
        String key = Base64.getUrlEncoder().withoutPadding().encodeToString(
                partition.getBytes(StandardCharsets.UTF_8)) + ":" + task.file().location();
        long bytes = FRAME_RESERVE_BYTES + key.getBytes(StandardCharsets.UTF_8).length + wire.length;
        if (bytes > window.maxSortInputBytes() - totalBytes) {
            throw new IOException("Iceberg compaction exceeds its bounded ordered task metadata");
        }
        totalBytes += bytes;
        var entry = new Entry(key, wire);
        if (writer == null && buffered.size() < window.files()
                && bytes <= window.metadataBytes() - bufferedBytes) {
            buffered.add(entry);
            bufferedBytes += bytes;
            return;
        }
        if (writer == null) {
            openSpill();
        }
        append(entry);
    }

    private void openSpill() throws IOException {
        var scratch = window.scratch().toRealPath();
        var uri = new org.apache.hadoop.fs.Path(tableLocation).toUri();
        Path localRoot = uri.getScheme() == null ? Path.of(tableLocation)
                : "file".equalsIgnoreCase(uri.getScheme()) ? Path.of(uri) : null;
        if (localRoot != null && scratch.startsWith(localRoot.toRealPath())) {
            throw new IOException("Iceberg compaction scratch must be outside its table root");
        }
        directory = Files.createTempDirectory(scratch, "pangrova-iceberg-compact-order-");
        writer = SequenceFile.createWriter(conf, SequenceFile.Writer.file(file("tasks")),
                SequenceFile.Writer.keyClass(Text.class), SequenceFile.Writer.valueClass(BytesWritable.class),
                SequenceFile.Writer.compression(SequenceFile.CompressionType.NONE));
        for (var entry : buffered) {
            append(entry);
        }
        buffered.clear();
        bufferedBytes = 0;
    }

    private void append(Entry entry) throws IOException {
        writer.append(new Text(entry.key()), new BytesWritable(entry.wire()));
        if (writer.getLength() > window.maxSortInputBytes()) {
            throw new IOException("Iceberg compaction physical sort input exceeds its admitted wire budget");
        }
    }

    /** Opens the single canonical input order, which can be paused between descriptors. */
    Cursor openCursor() throws IOException {
        if (visited) {
            throw new IllegalStateException("Iceberg compactable task order has already been consumed");
        }
        visited = true;
        if (writer == null) {
            buffered.sort(Comparator.comparing(Entry::key, Utf8Order::compareUnsigned));
            return new Cursor(buffered.iterator(), null);
        }
        writer.close();
        writer = null;
        // The SDK's external sort may create additional transient runs. The
        // complete admitted input and sorter memory remain bounded; the host
        // owns any stricter physical scratch quota for its invocation.
        var sorter = new SequenceFile.Sorter(FileSystem.getLocal(conf), Text.class, BytesWritable.class, conf);
        sorter.setMemory((int) Math.max(SORT_MEMORY_MIN_BYTES,
                Math.min(SORT_MEMORY_MAX_BYTES, window.metadataBytes())));
        sorter.setFactor(16);
        sorter.sort(new org.apache.hadoop.fs.Path[]{file("tasks")}, file("ordered"), true);
        return new Cursor(null, new SequenceFile.Reader(conf, SequenceFile.Reader.file(file("ordered"))));
    }

    /** A single decoded descriptor plus its previous canonical ordering key. */
    static final class Cursor implements AutoCloseable {
        private final Iterator<Entry> memory;
        private SequenceFile.Reader reader;
        private final Text key = new Text();
        private final BytesWritable value = new BytesWritable();
        private String previous;
        private boolean closed;

        Cursor(Iterator<Entry> memory, SequenceFile.Reader reader) {
            this.memory = memory;
            this.reader = reader;
        }

        Optional<OrderedTask> next() throws IOException {
            var wire = nextWire();
            if (wire.isEmpty()) return Optional.empty();
            var bytes = wire.orElseThrow();
            FileScanTask task;
            try {
                task = ScanTaskParser.fromJson(new String(bytes, StandardCharsets.UTF_8), true);
            } catch (RuntimeException failure) {
                throw new IOException("Cannot restore the original ordered Iceberg SDK task", failure);
            }
            return Optional.of(new OrderedTask(task, Integer.BYTES + bytes.length));
        }

        /** The V3 owner stores its complete original SDK JSON and sequence proof unchanged. */
        Optional<byte[]> nextWire() throws IOException {
            if (closed) throw new IllegalStateException("Iceberg task ordering cursor is closed");
            if (memory != null) {
                if (!memory.hasNext()) return Optional.empty();
                var entry = memory.next();
                return Optional.of(ordered(entry.key(), entry.wire(), entry.wire().length));
            }
            return reader.next(key, value)
                    ? Optional.of(ordered(key.toString(), value.getBytes(), value.getLength()))
                    : Optional.empty();
        }

        private byte[] ordered(String current, byte[] wire, int length) throws IOException {
            if (previous != null && Utf8Order.compareUnsigned(previous, current) >= 0) {
                throw new IOException("Iceberg compactable SDK file inventory does not have unique canonical order");
            }
            previous = current;
            return java.util.Arrays.copyOf(wire, length);
        }

        @Override
        public void close() throws IOException {
            if (reader != null) {
                reader.close();
                reader = null;
            }
            closed = true;
        }
    }

    private org.apache.hadoop.fs.Path file(String name) {
        return new org.apache.hadoop.fs.Path(directory.resolve(name).toUri());
    }

    @Override
    public void close() throws IOException {
        // Only remove private sort files after the owning writer has joined.
        if (writer != null) {
            writer.close();
            writer = null;
        }
        if (directory != null) {
            if (!FileSystem.getLocal(conf).delete(new org.apache.hadoop.fs.Path(directory.toUri()), true)) {
                throw new IOException("Could not remove Iceberg compaction ordering scratch");
            }
            directory = null;
        }
        buffered.clear();
        bufferedBytes = 0;
    }
}
