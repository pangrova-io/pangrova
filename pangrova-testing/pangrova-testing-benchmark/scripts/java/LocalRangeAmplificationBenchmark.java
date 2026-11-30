package org.pangrova.testing.benchmark.filesystem;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Locale;
import java.util.Map;
import java.util.Random;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.local.object.LocalObjectStoreAccessor;

/** Compares strong-version LOCAL provider reads with a raw positional read floor. */
public final class LocalRangeAmplificationBenchmark {
    private static final int BLOCK_BYTES = 1024 * 1024;
    private static final int BLOCK_COUNT = 64;
    private static final long OBJECT_BYTES = (long) BLOCK_BYTES * BLOCK_COUNT;
    private static final int RANGE_BYTES = 512;
    private static final int BLOCK_OFFSET = 73;
    private static final long OFFSET = 31L * BLOCK_BYTES + BLOCK_OFFSET;
    private static final String OBJECT_NAME = "actual.bin";
    private static final Path PROCESS_IO = Path.of("/proc/self/io");

    private LocalRangeAmplificationBenchmark() {}

    public static void main(String[] args) throws IOException {
        if (args.length != 1 || !Files.isDirectory(Path.of(args[0]))) {
            throw new IllegalArgumentException("Usage: LocalRangeAmplificationBenchmark <existing scratch directory>");
        }
        if (!Files.isReadable(PROCESS_IO)) {
            throw new IOException("Linux /proc/self/io is required for requested-byte measurement");
        }

        Path root = Files.createTempDirectory(Path.of(args[0]), "local-range-bench-");
        try {
            run(root);
        } finally {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    private static void run(Path root) throws IOException {
        var location = new ObjectLocation(
                new StorageProfile("local", StorageType.LOCAL, root.toString(), "", "", "", Map.of(), Map.of()),
                "fixtures");
        var accessor = new LocalObjectStoreAccessor(root);
        Path file = Files.createDirectories(root.resolve("fixtures")).resolve(OBJECT_NAME);
        byte[] block = new byte[BLOCK_BYTES];
        new Random(123).nextBytes(block);
        try (var out = Files.newOutputStream(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            for (int i = 0; i < BLOCK_COUNT; i++) {
                out.write(block);
            }
        }
        byte[] expected = Arrays.copyOfRange(block, BLOCK_OFFSET, BLOCK_OFFSET + RANGE_BYTES);

        // Warm the actual provider and raw path, class loading and OS cache.
        var initial = accessor.head(location, OBJECT_NAME);
        verifyProviderRead(accessor, location, initial.providerVersion(), expected);
        verifyRawRead(file, expected);
        System.out.println("sample,mode,object_bytes,useful_bytes,head_rchar,range_rchar,elapsed_ms");

        for (int sample = 1; sample <= 3; sample++) {
            long before = requestedReadBytes();
            long start = System.nanoTime();
            var stat = accessor.head(location, OBJECT_NAME);
            long headNanos = System.nanoTime() - start;
            long afterHead = requestedReadBytes();
            if (stat.size() != OBJECT_BYTES) {
                throw new AssertionError("Unexpected object size");
            }

            start = System.nanoTime();
            verifyProviderRead(accessor, location, stat.providerVersion(), expected);
            long rangeNanos = System.nanoTime() - start;
            long afterRange = requestedReadBytes();
            print(sample, "provider-head", 0, afterHead - before, 0, headNanos);
            print(sample, "provider-range", RANGE_BYTES, 0, afterRange - afterHead, rangeNanos);

            before = requestedReadBytes();
            start = System.nanoTime();
            verifyRawRead(file, expected);
            long rawNanos = System.nanoTime() - start;
            print(sample, "raw-positional-range", RANGE_BYTES, 0, requestedReadBytes() - before, rawNanos);
        }
    }

    private static void verifyProviderRead(
            LocalObjectStoreAccessor accessor, ObjectLocation location, String version, byte[] expected)
            throws IOException {
        try (var input = accessor.openRange(location, OBJECT_NAME, OFFSET, RANGE_BYTES, version)) {
            byte[] actual = input.readNBytes(RANGE_BYTES + 1);
            if (!Arrays.equals(expected, actual)) {
                throw new AssertionError("Provider returned incorrect range");
            }
        }
    }

    private static void verifyRawRead(Path file, byte[] expected) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.READ)) {
            ByteBuffer buffer = ByteBuffer.allocate(RANGE_BYTES);
            while (buffer.hasRemaining()) {
                if (channel.read(buffer, OFFSET + buffer.position()) <= 0) {
                    throw new EOFException("Incomplete raw positional read");
                }
            }
            if (!Arrays.equals(expected, buffer.array())) {
                throw new AssertionError("Raw read returned incorrect range");
            }
        }
    }

    private static long requestedReadBytes() throws IOException {
        for (String line : Files.readAllLines(PROCESS_IO)) {
            if (line.startsWith("rchar:")) {
                return Long.parseLong(line.substring(6).strip());
            }
        }
        throw new IOException("Process read-byte counter unavailable");
    }

    private static void print(int sample, String mode, int usefulBytes, long headBytes, long rangeBytes, long nanos) {
        System.out.printf(Locale.ROOT, "%d,%s,%d,%d,%d,%d,%.3f%n",
                sample, mode, OBJECT_BYTES, usefulBytes, headBytes, rangeBytes, nanos / 1_000_000.0);
    }
}
