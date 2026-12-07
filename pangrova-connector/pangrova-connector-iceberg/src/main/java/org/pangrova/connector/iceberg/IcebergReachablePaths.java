package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/** Per-sweep exact mark set. Large tables spill keys before the provider sweep starts. */
final class IcebergReachablePaths implements AutoCloseable {
    private static final int SORT_BYTES = 8 * 1024 * 1024;
    private static final int PAGE_KEYS = 128;
    private static final long ESTIMATED_MARK_OVERHEAD = 96L;
    private final Set<String> recent = new HashSet<>();
    private final long memoryBudget;
    private final Path scratch;
    private final Configuration conf = new Configuration(false);
    private final Text key = new Text();
    private Path directory;
    private final Path tableRoot;
    private final Text[] page = new Text[PAGE_KEYS];
    private int pageSize;
    private long pageStart;
    private long weight;
    private long count;
    private boolean sealed;
    private SequenceFile.Writer writer;
    private SequenceFile.Reader reader;
    private RandomAccessFile offsets;

    IcebergReachablePaths(String location) {
        this(Path.of(System.getProperty("java.io.tmpdir")), SORT_BYTES, localTableRoot(location));
    }

    private static Path localTableRoot(String location) {
        var uri = new org.apache.hadoop.fs.Path(location).toUri();
        if (uri.getScheme() == null) {
            return Path.of(location);
        }
        return "file".equalsIgnoreCase(uri.getScheme()) ? Path.of(uri) : null;
    }

    IcebergReachablePaths(Path scratch, long memoryBudget) {
        this(scratch, memoryBudget, null);
    }

    IcebergReachablePaths(Path scratch, long memoryBudget, Path tableRoot) {
        this.tableRoot = tableRoot;
        this.scratch = scratch;
        this.memoryBudget = memoryBudget;
        conf.set("io.serializations", "org.apache.hadoop.io.serializer.WritableSerialization");
        conf.set("fs.defaultFS", "file:///");
    }

    void add(String path) throws IOException {
        Objects.requireNonNull(path, "Incomplete Iceberg reachability: null path");
        if (sealed) {
            throw new IllegalStateException("Reachability already sealed");
        }
        if (writer == null) {
            if (!recent.add(path)) {
                return;
            }
            weight += ESTIMATED_MARK_OVERHEAD + 2L * path.length();
            if (weight <= memoryBudget) {
                return;
            }
            if (tableRoot != null && scratch.toRealPath().startsWith(tableRoot.toRealPath())) {
                throw new IOException("Iceberg reachability scratch must be outside the swept table");
            }
            directory = Files.createTempDirectory(scratch, "pangrova-iceberg-marks-");
            writer = SequenceFile.createWriter(conf, SequenceFile.Writer.file(file("marks")),
                    SequenceFile.Writer.keyClass(Text.class), SequenceFile.Writer.valueClass(NullWritable.class),
                    SequenceFile.Writer.compression(SequenceFile.CompressionType.NONE));
            for (String retained : recent) {
                append(retained);
            }
            recent.clear();
        } else {
            append(path);
        }
    }

    private void append(String path) throws IOException {
        key.set(path);
        writer.append(key, NullWritable.get());
    }

    void seal() throws IOException {
        if (sealed) {
            throw new IllegalStateException("Reachability already sealed");
        }
        if (writer != null) {
            writer.close();
            writer = null;
            var sorter = new SequenceFile.Sorter(FileSystem.getLocal(conf), Text.class, NullWritable.class, conf);
            sorter.setMemory(SORT_BYTES);
            sorter.setFactor(16);
            sorter.sort(new org.apache.hadoop.fs.Path[]{file("marks")}, file("ordered"), true);
            reader = new SequenceFile.Reader(conf, SequenceFile.Reader.file(file("ordered")));
            // Keep even the sparse/random lookup index off heap. Record only distinct keys.
            try (var out = new DataOutputStream(new BufferedOutputStream(
                    Files.newOutputStream(directory.resolve("offsets"))))) {
                Text previous = null;
                long position = reader.getPosition();
                while (reader.next(key)) {
                    if (previous == null || !previous.equals(key)) {
                        out.writeLong(position);
                        count++;
                        if (previous == null) {
                            previous = new Text();
                        }
                        previous.set(key);
                    }
                    position = reader.getPosition();
                }
            }
            offsets = new RandomAccessFile(directory.resolve("offsets").toFile(), "r");
        }
        sealed = true;
    }

    boolean contains(String path) throws IOException {
        if (!sealed) {
            throw new IllegalStateException("Incomplete Iceberg reachability");
        }
        if (reader == null) {
            return recent.contains(path);
        }
        var sought = new Text(path);
        if (pageSize != 0 && sought.compareTo(page[0]) >= 0) {
            if (sought.compareTo(page[pageSize - 1]) <= 0) {
                return java.util.Arrays.binarySearch(page, 0, pageSize, sought) >= 0;
            }
            // Prefix listings are commonly ordered. Advancing one key page avoids
            // an independent on-disk binary search for every adjacent object.
            if (pageStart + pageSize < count) {
                loadPage(pageStart + pageSize);
                if (sought.compareTo(page[0]) < 0) {
                    return false;
                }
                if (sought.compareTo(page[pageSize - 1]) <= 0) {
                    return java.util.Arrays.binarySearch(page, 0, pageSize, sought) >= 0;
                }
            } else {
                return false;
            }
        }
        long low = 0;
        long high = count;
        while (low < high) {
            long mid = low + ((high - low) >>> 1);
            offsets.seek(Math.multiplyExact(mid, Long.BYTES));
            reader.seek(offsets.readLong());
            if (!reader.next(key)) {
                throw new IOException("Incomplete Iceberg reachability index");
            }
            int cmp = key.compareTo(sought);
            if (cmp == 0) {
                loadPage(mid);
                return true;
            }
            if (cmp < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        if (count != 0) {
            loadPage(Math.min(low, count - 1));
        }
        return false;
    }

    private void loadPage(long position) throws IOException {
        pageStart = position - position % PAGE_KEYS;
        pageSize = Math.toIntExact(Math.min(PAGE_KEYS, count - pageStart));
        offsets.seek(Math.multiplyExact(pageStart, Long.BYTES));
        for (int i = 0; i < pageSize; i++) {
            long next = offsets.readLong();
            if (reader.getPosition() != next) {
                reader.seek(next);
            }
            if (page[i] == null) {
                page[i] = new Text();
            }
            if (!reader.next(page[i])) {
                throw new IOException("Incomplete Iceberg reachability index");
            }
        }
    }

    private org.apache.hadoop.fs.Path file(String name) {
        return new org.apache.hadoop.fs.Path(directory.resolve(name).toUri());
    }

    @Override
    public void close() throws IOException {
        try (var openWriter = writer; var openReader = reader; var openOffsets = offsets) {
            // Close in reverse acquisition order before unlinking owned scratch.
        } finally {
            if (directory != null) {
                // All sorter output lives in this invocation's private directory.
                if (!FileSystem.getLocal(conf).delete(new org.apache.hadoop.fs.Path(directory.toUri()), true)) {
                    throw new IOException("Could not remove Iceberg reachability scratch");
                }
            }
        }
    }
}
