package org.pangrova.client.cli;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Objects;
import java.util.Set;

/** Local exclusive durable receipt owner. No silent replacement of unrelated files or non-atomic fallback. */
final class LocalReceiptStore implements AutoCloseable {
    private final Path path;
    private final Path directory;
    private final int maxBytes;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private String previous;

    LocalReceiptStore(Path receipt, int maxBytes) throws IOException {
        this.path = absoluteFile(receipt);
        this.directory = parent(path);
        if (maxBytes < 1 || maxBytes == Integer.MAX_VALUE) throw new IllegalArgumentException("Invalid receipt bound");
        this.maxBytes = maxBytes;
        Path lockPath = lockPath(path);
        if (!Files.isDirectory(directory)) throw new IOException("Local receipt directory does not exist");
        lockChannel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS);
        try {
            if (lockChannel.size() != 0) throw new IOException("Local receipt lock path contains unexpected data");
            lock = acquire(lockChannel);
        } catch (IOException | RuntimeException failure) {
            try {
                lockChannel.close();
            } catch (IOException cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    static Path absoluteFile(Path path) {
        Path normalized = Objects.requireNonNull(path, "Local path").toAbsolutePath().normalize();
        if (normalized.getFileName() == null || normalized.getParent() == null) {
            throw new IllegalArgumentException("A dedicated local file path is required");
        }
        return normalized;
    }

    static Path parent(Path path) {
        Path directory = path.getParent();
        if (directory == null) throw new IllegalArgumentException("Local path has no directory");
        return directory;
    }

    static Path lockPath(Path path) {
        Path name = path.getFileName();
        if (name == null) throw new IllegalArgumentException("Local receipt path has no file name");
        return parent(path).resolve(name + ".lock");
    }

    static boolean exists(Path path) {
        return Files.exists(path, LinkOption.NOFOLLOW_LINKS);
    }

    static void requireDistinct(Path... paths) throws IOException {
        for (int left = 0; left < paths.length; left++) {
            for (int right = left + 1; right < paths.length; right++) {
                if (paths[left].equals(paths[right]) || (exists(paths[left]) && exists(paths[right])
                        && Files.isSameFile(paths[left], paths[right]))) {
                    throw new IOException("Local data, receipt and lock must use distinct local files");
                }
            }
        }
    }

    static FileLock acquire(FileChannel channel) throws IOException {
        return acquire(channel, false);
    }

    static FileLock acquireShared(FileChannel channel) throws IOException {
        return acquire(channel, true);
    }

    private static FileLock acquire(FileChannel channel, boolean shared) throws IOException {
        try {
            FileLock lock = channel.tryLock(0, Long.MAX_VALUE, shared);
            if (lock == null) throw new IOException("Local data or receipt is already owned");
            return lock;
        } catch (OverlappingFileLockException busy) {
            throw new IOException("Local data or receipt is already owned");
        }
    }

    String load() throws IOException {
        previous = read();
        return previous;
    }

    private String read() throws IOException {
        return readExact(path, maxBytes);
    }

    static void requirePrivate(Path path) throws IOException {
        var view = Files.getFileAttributeView(path, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        if (view == null || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Private receipt requires a permission-protected regular local file");
        }
        var permissions = view.readAttributes().permissions();
        if (!permissions.contains(java.nio.file.attribute.PosixFilePermission.OWNER_READ)
                || !PosixFilePermissions.fromString("rw-------").containsAll(permissions)) {
            throw new IOException("Private receipt requires owner-only permissions");
        }
    }

    /** Read an immutable caller-supplied receipt without creating or mutating any local file. */
    static String readExact(Path path, int maxBytes) throws IOException {
        if (maxBytes < 1 || maxBytes == Integer.MAX_VALUE) throw new IllegalArgumentException("Invalid receipt bound");
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Local receipt must be an existing regular file");
        }
        try (var input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(Math.addExact(maxBytes, 1));
            if (bytes.length > maxBytes) throw new IOException("Local receipt exceeds its byte bound");
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        }
    }

    void persist(String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > maxBytes) throw new IOException("Local receipt exceeds its byte bound");
        if (previous == null && exists(path)) throw new IOException("Local receipt already exists; resume explicitly");
        if (previous != null && !previous.equals(read())) {
            throw new IOException("Local receipt changed outside its owner");
        }
        Path draft = privateDraft();
        try {
            try (var output = FileChannel.open(draft, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) output.write(buffer);
                output.force(true);
            }
            if (previous == null) {
                // A hard link publishes the prepared file atomically without replacing any existing name.
                Files.createLink(path, draft);
            } else {
                Files.move(draft, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
            forceDirectory(directory);
            previous = json;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                Files.deleteIfExists(draft);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        if (Files.deleteIfExists(draft)) forceDirectory(directory);
    }

    private Path privateDraft() throws IOException {
        if (Files.getFileStore(directory).supportsFileAttributeView("posix")) {
            return Files.createTempFile(directory, ".pangrova-receipt-", ".tmp",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        }
        return Files.createTempFile(directory, ".pangrova-receipt-", ".tmp");
    }

    static FileChannel createPrivateData(Path path) throws IOException {
        var options = Set.<java.nio.file.OpenOption>of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS);
        if (Files.getFileStore(parent(path)).supportsFileAttributeView("posix")) {
            return FileChannel.open(path, options,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        }
        return FileChannel.open(path, options);
    }

    static void forceDirectory(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    @Override
    public void close() throws IOException {
        try (lockChannel) {
            lock.close();
        }
    }
}
