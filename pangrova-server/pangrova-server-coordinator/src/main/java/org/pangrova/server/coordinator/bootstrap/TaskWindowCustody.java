package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Objects;

/** Write-once evidence beside the locked incarnation ledger. No local record authorizes a send or a release. */
record TaskWindowCustody(Path directory, Object fileKey, ProcessIncarnationStore.Identity process) {
    private static final int MAX_INTENT = 64 * 1024;

    static TaskWindowCustody begin(Path admission, String incarnation, String execution) throws IOException {
        return begin(admission, incarnation, execution, com.google.protobuf.ByteString.EMPTY);
    }

    static TaskWindowCustody begin(Path admission, String incarnation, String execution,
            com.google.protobuf.ByteString partition) throws IOException {
        Path root = admission.toRealPath();
        var process = ProcessIncarnationStore.readPublishedIdentity(root);
        if (!incarnation.equals(process.incarnationId())) throw new IOException("Foreign task window process");
        String suffix = partition.isEmpty() ? "" : "-" + Sha256Digests.sha256Hex(partition.toByteArray());
        var directory = root.resolve("task-window-" + Sha256Digests.sha256Hex(execution) + suffix);
        Files.createDirectory(directory, PosixFilePermissions.asFileAttribute(
                PosixFilePermissions.fromString("rwx------")));
        sync(root);
        return new TaskWindowCustody(directory, identity(directory), process);
    }

    private static Object identity(Path directory) throws IOException {
        var attributes = Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        Path parent = directory.getParent();
        Object key = attributes.fileKey();
        if (parent == null || !attributes.isDirectory() || key == null
                || !Files.getOwner(directory).equals(Files.getOwner(parent))
                || !Files.getPosixFilePermissions(directory).equals(PosixFilePermissions.fromString("rwx------"))) {
            throw new IOException("Untrusted task window storage");
        }
        return key;
    }

    void requireCurrent() throws IOException {
        if (!Objects.equals(fileKey, identity(directory))
                || !process.equals(ProcessIncarnationStore.readPublishedIdentity(directory.getParent()))) {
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
        if (!action.matches("[a-z-]{1,32}")) throw new IllegalArgumentException("Invalid window action");
        try (var channel = FileChannel.open(directory.resolve(action), StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            var buffer = ByteBuffer.wrap(original);
            while (buffer.hasRemaining()) {
                if (channel.write(buffer) <= 0) throw new IOException("Incomplete task window record");
            }
            channel.force(true);
        }
        sync(directory);
        requireCurrent();
    }

    TaskWindowMutationRequest original(TaskWindowMutationRequest expected) throws IOException {
        requireCurrent();
        var bytes = expected.toByteArray();
        if (bytes.length == 0 || bytes.length > MAX_INTENT) throw new IOException("Invalid task window operation");
        try (var input = Files.newInputStream(directory.resolve(action(expected)), LinkOption.NOFOLLOW_LINKS)) {
            if (!Arrays.equals(bytes, input.readNBytes(bytes.length + 1))) {
                throw new IOException("Changed original task window operation");
            }
        }
        return expected;
    }

    static String action(TaskWindowMutationRequest original) {
        return original.getActionCase().name().toLowerCase(java.util.Locale.ROOT);
    }
}
