package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;

/** Capture actual original RECLUSTER acceptance; optionally reject only that run's terminal success. */
record ReclusterTerminalGate(Path directory) implements ClientInterceptor {
    private record Selected(UUID run, boolean creation, boolean terminalSuccess) {}

    @Override public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method,
            CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            private SourceAuthorityMutationRequest original;
            private Selected selected;

            @Override public void start(Listener<S> listener, io.grpc.Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    @Override public void onMessage(S response) {
                        if (selected != null && selected.creation() && response instanceof SourceAuthorityMutationResponse reply
                                && reply.hasReceipt() && reply.getReceipt().getOperationId().equals(original.getOperationId())
                                && reply.getReceipt().getIntentSha256().equals(original.getIntentSha256())
                                && reply.getReceipt().getTableMaintenanceSha256().equals(original.getOperationId())) {
                            try {
                                var marker = directory.resolve("original-recluster");
                                if (Files.notExists(marker)) {
                                    Files.writeString(marker, selected.run().toString(), StandardOpenOption.CREATE_NEW);
                                } else if (!Files.readString(marker).equals(selected.run().toString())) {
                                    throw new IOException("Different re-cluster run admitted while armed");
                                }
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                        }
                        super.onMessage(response);
                    }
                }, headers);
            }

            @Override public void sendMessage(Q message) {
                if (message instanceof SourceAuthorityMutationRequest command
                        && Files.isRegularFile(directory.resolve("record-recluster"))) {
                    try {
                        selected = select(command);
                        original = command;
                        var marker = directory.resolve("original-recluster");
                        if (selected != null && selected.terminalSuccess()
                                && Files.isRegularFile(directory.resolve("hold-recluster")) && Files.isRegularFile(marker)
                                && Files.readString(marker).equals(selected.run().toString())) {
                            Files.writeString(directory.resolve("rejected-" + selected.run()), "original terminal not sent",
                                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                            super.cancel("Isolated original re-cluster terminal fault", null);
                            throw Status.ABORTED.withDescription("Injected original re-cluster terminal fault").asRuntimeException();
                        }
                    } catch (IOException failure) {
                        super.cancel("Unable to read exact test gate", failure);
                        throw new UncheckedIOException(failure);
                    }
                }
                super.sendMessage(message);
            }
        };
    }

    private static Selected select(SourceAuthorityMutationRequest command) throws IOException {
        if (!command.hasTableMaintenance()) return null;
        var envelope = command.getTableMaintenance();
        if (envelope.getSchemaVersion() != 1
                || envelope.getKind() != SourceIntentKind.SOURCE_INTENT_KIND_TABLE_MAINTENANCE_VALUE) return null;
        try (var in = new DataInputStream(envelope.getCanonicalOriginalBody().newInput())) {
            in.skipNBytes(32);
            if (in.readLong() <= 0) return null;
            in.skipNBytes(in.readUnsignedShort());
            in.skipNBytes(in.readUnsignedShort());
            int action = in.readUnsignedByte();
            if (action != 2 && action != 3) return null;
            var run = new UUID(in.readLong(), in.readLong());
            if (run.equals(new UUID(0, 0))) return null;
            if (action == 2) {
                in.skipNBytes(16);
                return in.readUnsignedByte() == 2 ? new Selected(run, true, false) : null;
            }
            in.skipNBytes(32);
            return in.readUnsignedByte() == 1 ? new Selected(run, false, true) : null;
        }
    }
}
