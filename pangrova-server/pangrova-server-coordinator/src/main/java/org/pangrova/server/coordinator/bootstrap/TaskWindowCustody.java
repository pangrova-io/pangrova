package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/**
 * Write-once evidence beside the locked incarnation ledger. No local record
 * authorizes a send or a release. A successor process in the same ownership
 * domain may only read the exact original for status resolution; it can never
 * adopt or rewrite the predecessor's operation.
 */
record TaskWindowCustody(Path directory, Object fileKey, ProcessIncarnationStore.Identity process,
        boolean recovered, String ownershipDomain) {
    private static final int MAX_INTENT = 64 * 1024;
    private static final int MAX_RECORD = 256 * 1024;
    private static final String DOMAIN = "ownership-domain";

    static TaskWindowCustody begin(Path admission, String incarnation, String execution) throws IOException {
        return begin(admission, incarnation, execution, com.google.protobuf.ByteString.EMPTY);
    }

    static TaskWindowCustody begin(Path admission, String incarnation, String execution,
            com.google.protobuf.ByteString partition) throws IOException {
        Path root = admission.toRealPath();
        var process = ProcessIncarnationStore.readPublishedIdentity(root);
        if (!incarnation.equals(process.incarnationId())) throw new IOException("Foreign task window process");
        Path directory = path(root, execution, partition);
        Files.createDirectory(directory, PosixFilePermissions.asFileAttribute(
                PosixFilePermissions.fromString("rwx------")));
        writeNew(directory.resolve(DOMAIN), process.ownershipDomainId().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        sync(root);
        return new TaskWindowCustody(directory, identity(directory), process, false, process.ownershipDomainId());
    }

    private static Path path(Path root, String execution, com.google.protobuf.ByteString partition) {
        String suffix = partition.isEmpty() ? "" : "-" + Sha256Digests.sha256Hex(partition.toByteArray());
        return root.resolve("task-window-" + Sha256Digests.sha256Hex(execution) + suffix);
    }

    /** Reopens a current-process custody directory without creating or adopting a predecessor. */
    static TaskWindowCustody current(Path admission, String incarnation, String execution,
            com.google.protobuf.ByteString partition) throws IOException {
        Path root = admission.toRealPath();
        var process = ProcessIncarnationStore.readPublishedIdentity(root);
        if (!incarnation.equals(process.incarnationId())) throw new IOException("Foreign task window process");
        Path directory = path(root, execution, partition);
        Object key = identity(directory);
        if (!process.ownershipDomainId().equals(readDomain(directory))) {
            throw new IOException("Foreign task window ownership domain");
        }
        return new TaskWindowCustody(directory, key, process, false, process.ownershipDomainId());
    }

    /** Read-only recovery of a predecessor's exact original within the same ownership domain. */
    static Optional<TaskWindowCustody> recover(Path admission, String execution,
            com.google.protobuf.ByteString partition) throws IOException {
        Path root = admission.toRealPath();
        var process = ProcessIncarnationStore.readPublishedIdentity(root);
        Path directory = path(root, execution, partition);
        Object key;
        try {
            key = identity(directory);
        } catch (NoSuchFileException absent) {
            return Optional.empty();
        }
        String domain = readDomain(directory);
        if (!process.ownershipDomainId().equals(domain)) {
            throw new IOException("Foreign task window ownership domain");
        }
        return Optional.of(new TaskWindowCustody(directory, key, process, true, domain));
    }

    private static Object identity(Path directory) throws IOException {
        var attributes = Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        Path parent = directory.getParent();
        Object key = attributes.fileKey();
        if (parent == null || !attributes.isDirectory() || attributes.isSymbolicLink() || key == null
                || !Files.getOwner(directory).equals(Files.getOwner(parent))
                || !Files.getPosixFilePermissions(directory).equals(PosixFilePermissions.fromString("rwx------"))) {
            throw new IOException("Untrusted task window storage");
        }
        return key;
    }

    private static String readDomain(Path directory) throws IOException {
        byte[] raw = readFile(directory.resolve(DOMAIN), 128);
        String value = new String(raw, java.nio.charset.StandardCharsets.UTF_8);
        if (value.isBlank() || value.length() > 128) throw new IOException("Invalid task window ownership domain");
        return value;
    }

    private static byte[] readFile(Path file, int max) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            long size = channel.size();
            if (size <= 0 || size > max) throw new IOException("Invalid task window record size");
            ByteBuffer buffer = ByteBuffer.allocate((int) size);
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) <= 0) throw new IOException("Incomplete task window record");
            }
            return buffer.array();
        }
    }

    private static void writeNew(Path target, byte[] bytes) throws IOException {
        try (var channel = FileChannel.open(target, StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            var buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                if (channel.write(buffer) <= 0) throw new IOException("Incomplete task window record");
            }
            channel.force(true);
        }
    }

    void requireCurrent() throws IOException {
        var published = ProcessIncarnationStore.readPublishedIdentity(directory.getParent());
        if (!Objects.equals(fileKey, identity(directory))
                || !ownershipDomain.equals(published.ownershipDomainId())
                || !ownershipDomain.equals(readDomain(directory))
                || (!recovered && !process.equals(published))) {
            throw new IOException("Lost original task window custody");
        }
    }

    private static void sync(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            channel.force(true);
        }
    }

    void save(String action, byte[] original) throws IOException {
        requireCurrent();
        if (recovered) throw new IOException("Recovered task window custody cannot adopt a new original");
        if (!action.matches("[a-z][a-z-]{0,31}") || DOMAIN.equals(action)) {
            throw new IllegalArgumentException("Invalid window action");
        }
        if (original == null || original.length == 0 || original.length > MAX_RECORD) {
            throw new IOException("Invalid task window original");
        }
        writeNew(directory.resolve(action), original);
        sync(directory);
        requireCurrent();
    }

    /** Idempotently store one exact original under the current process before external dispatch. */
    void saveOnce(String action, byte[] original) throws IOException {
        requireCurrent();
        if (recovered) throw new IOException("Recovered task window custody cannot adopt a new original");
        if (!action.matches("[a-z][a-z-]{0,31}") || DOMAIN.equals(action)) {
            throw new IllegalArgumentException("Invalid window action");
        }
        if (original == null || original.length == 0 || original.length > MAX_RECORD) {
            throw new IOException("Invalid task window original");
        }
        Path target = directory.resolve(action);
        try {
            byte[] existing = readFile(target, MAX_RECORD);
            if (!Arrays.equals(existing, original)) throw new IOException("Changed original task window record");
            return;
        } catch (NoSuchFileException absent) {
            // Persist the first write below.
        }
        try {
            writeNew(target, original);
        } catch (java.nio.file.FileAlreadyExistsException raced) {
            if (!Arrays.equals(readFile(target, MAX_RECORD), original)) {
                throw new IOException("Changed original task window record");
            }
            return;
        }
        sync(directory);
        requireCurrent();
    }

    /** Exact bytes retained under the original action name; absence is explicit. */
    Optional<byte[]> originalBytes(String action, int maxBytes) throws IOException {
        requireCurrent();
        try {
            byte[] bytes = readFile(directory.resolve(action), maxBytes);
            return Optional.of(bytes);
        } catch (NoSuchFileException absent) {
            return Optional.empty();
        }
    }

    TaskWindowMutationRequest original(TaskWindowMutationRequest expected) throws IOException {
        requireCurrent();
        var bytes = expected.toByteArray();
        if (bytes.length == 0 || bytes.length > MAX_INTENT) throw new IOException("Invalid task window operation");
        byte[] stored = readFile(directory.resolve(action(expected)), MAX_INTENT);
        if (!Arrays.equals(bytes, stored)) {
            throw new IOException("Changed original task window operation");
        }
        return expected;
    }

    static String action(TaskWindowMutationRequest original) {
        return original.getActionCase().name().toLowerCase(java.util.Locale.ROOT);
    }
}
