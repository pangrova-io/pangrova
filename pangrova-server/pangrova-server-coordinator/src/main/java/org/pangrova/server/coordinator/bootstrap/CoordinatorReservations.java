package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.UUID;

/** The original operation locator never confers authority or grants an execution lease. */
final class CoordinatorReservations {
    private static final int MAX_BYTES = 4096;
    private final ProcessIncarnationStore process;
    private final Path directory;
    private final ArrayDeque<ExecutionOwnerMutationRequest> previous = new ArrayDeque<>();

    CoordinatorReservations(ProcessIncarnationStore process) {
        this.process = process;
        try {
            directory = process.claimCoordinatorReservationDirectory();
            try (var entries = Files.newDirectoryStream(directory, "*.reservation")) {
                for (var file : entries) {
                    var original = read(file);
                    if (!file.equals(path(token(original))) || !retired(original)) {
                        throw new IOException("Foreign Coordinator reservation locator");
                    }
                    previous.addLast(original);
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot select original Coordinator reservations", failure);
        }
    }

    private static ExecutionOwnerMutationRequest read(Path file) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Coordinator reservation is not a regular file");
        }
        try (var channel = FileChannel.open(file, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            if (channel.size() <= 0 || channel.size() > MAX_BYTES) throw new IOException("Invalid reservation size");
            var buffer = ByteBuffer.allocate((int) channel.size());
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) < 0) throw new IOException("Truncated reservation locator");
            }
            var request = ExecutionOwnerMutationRequest.parseFrom(buffer.array());
            var operation = request.getOperationId().toStringUtf8();
            if (token(request) <= 0 || request.getExecutionId().isBlank()
                    || !request.getOperationId().isValidUtf8() || !UUID.fromString(operation).toString().equals(operation)
                    || !java.util.Arrays.equals(request.toByteArray(), buffer.array())) {
                throw new IOException("Invalid Coordinator reservation locator");
            }
            return request;
        }
    }

    private static long token(ExecutionOwnerMutationRequest original) {
        return original.getReserveCoordinatorWork().getExpected().getFencingToken();
    }

    private Path path(long token) {
        return directory.resolve(token + ".reservation");
    }

    private boolean retired(ExecutionOwnerMutationRequest original) {
        var action = original.getReserveCoordinatorWork();
        return process.isRetired(new ProcessIncarnationStore.Identity(
                action.getDomainId(), action.getExpected().getOwnerIncarnation()));
    }

    void save(ExecutionOwnerMutationRequest original) {
        var action = original.getReserveCoordinatorWork();
        if (!process.identity().equals(new ProcessIncarnationStore.Identity(
                action.getDomainId(), action.getExpected().getOwnerIncarnation()))
                || token(original) <= 0 || original.getSerializedSize() > MAX_BYTES) {
            throw new IllegalStateException("Invalid local reservation");
        }
        var temp = directory.resolve(token(original) + ".pending");
        try {
            try (var file = FileChannel.open(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
                    LinkOption.NOFOLLOW_LINKS)) {
                var bytes = ByteBuffer.wrap(original.toByteArray());
                while (bytes.hasRemaining()) file.write(bytes);
                file.force(true);
            }
            Files.move(temp, path(token(original)), StandardCopyOption.ATOMIC_MOVE);
            syncDirectory();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot publish Coordinator reservation locator", failure);
        }
    }

    void clear(long token) {
        process.identity();
        try {
            if (Files.deleteIfExists(path(token))) syncDirectory();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot clear Coordinator reservation locator", failure);
        }
    }

    private void syncDirectory() throws IOException {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    synchronized boolean pending() {
        return !previous.isEmpty();
    }

    synchronized ExecutionOwnerMutationRequest next() {
        var request = previous.removeFirst();
        previous.addLast(request);
        if (!retired(request)) throw new IllegalStateException("Coordinator ledger ownership lost");
        return request;
    }

    synchronized void resolved(ExecutionOwnerMutationRequest request) {
        clear(token(request));
        previous.removeLastOccurrence(request);
    }
}
