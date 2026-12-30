package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;

/** Record the actually admitted managed redo and hold its exact terminal commit before the real transport. */
record OriginalWriteTerminalHold(Path directory) implements ClientInterceptor {
    @Override public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method,
            CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            private QueryJournalMutationRequest reserve;
            @Override public void start(Listener<S> listener, io.grpc.Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    @Override public void onMessage(S response) {
                        if (reserve != null && response instanceof QueryJournalMutationResponse reply
                                && reply.hasReceipt() && reply.getReceipt().hasProgress()
                                && reserve.getOperationId().equals(reply.getReceipt().getOperationId())
                                && reserve.getIntentSha256().equals(reply.getReceipt().getIntentSha256())) {
                            try {
                                var marker = directory.resolve("original-write-id");
                                String id = reply.getReceipt().getProgress().getQueryId();
                                if (id.isBlank()) throw new IOException("Missing original write ID");
                                if (Files.notExists(marker)) Files.writeString(marker, id, StandardOpenOption.CREATE_NEW);
                                else if (!Files.readString(marker).equals(id)) throw new IOException("Different write admitted");
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                        }
                        super.onMessage(response);
                    }
                }, headers);
            }

            @Override public void sendMessage(Q message) {
                var armed = directory.resolve("hold-write-terminal");
                if (message instanceof QueryJournalMutationRequest command && Files.isRegularFile(armed)) {
                    try {
                        if (command.hasReserveWrite()) reserve = command;
                        if (command.hasCommitTerminal()) {
                            var marker = directory.resolve("original-write-id");
                            String id = terminalQuery(command);
                            if (Files.isRegularFile(marker) && id.equals(Files.readString(marker))) {
                                var held = directory.resolve("held-terminal");
                                var contents = List.of(id, java.util.HexFormat.of().formatHex(
                                        command.getOperationId().toByteArray()));
                                if (Files.notExists(held)) {
                                    var temp = Files.createTempFile(directory, "original-write-", ".tmp");
                                    Files.write(temp, contents);
                                    Files.move(temp, held, StandardCopyOption.ATOMIC_MOVE);
                                }
                                if (!Files.readAllLines(held).equals(contents)) throw new IOException("Terminal intent changed");
                                long start = System.nanoTime();
                                while (Files.isRegularFile(armed)) {
                                    if (System.nanoTime() - start >= Duration.ofMinutes(2).toNanos()) {
                                        throw Status.DEADLINE_EXCEEDED.withDescription("Original write gate was not released")
                                                .asRuntimeException();
                                    }
                                    try { Thread.sleep(20); }
                                    catch (InterruptedException stopped) {
                                        Thread.currentThread().interrupt();
                                        throw Status.CANCELLED.withCause(stopped).asRuntimeException();
                                    }
                                }
                            }
                        }
                    } catch (IOException failure) {
                        super.cancel("Original write gate failed", failure);
                        throw new UncheckedIOException(failure);
                    }
                }
                super.sendMessage(message);
            }
        };
    }

    private static String terminalQuery(QueryJournalMutationRequest command) throws IOException {
        var envelope = command.getCommitTerminal();
        if (envelope.getSchemaVersion() != 1) throw new IOException("Wrong terminal schema");
        try (var in = new DataInputStream(envelope.getCanonicalOriginalBody().newInput())) {
            if (in.readUnsignedByte() != 11) throw new IOException("Not the exact terminal action");
            int length = in.readUnsignedShort();
            if (length < 1 || length > 1024) throw new IOException("Unbounded original query ID");
            byte[] id = in.readNBytes(length);
            if (id.length != length) throw new IOException("Truncated original query ID");
            return new String(id, StandardCharsets.UTF_8);
        }
    }
}
