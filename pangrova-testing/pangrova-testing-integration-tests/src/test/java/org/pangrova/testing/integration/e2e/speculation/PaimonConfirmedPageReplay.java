package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** Exercise exact idempotence only AFTER a successful original issue/settle. Unknown acknowledgments never enter here. */
final class PaimonConfirmedPageReplay implements ClientInterceptor {
    private final Path directory;
    private final java.util.Set<String> covered = ConcurrentHashMap.newKeySet();
    PaimonConfirmedPageReplay(Path directory) { this.directory = directory; }

    private record Page(UUID table, UUID run, long epoch, long ordinal, int action) {}

    @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,
            CallOptions options, Channel channel) {
        return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
            private volatile Q original;
            private volatile SourceAuthorityMutationRequest request;
            private volatile Page page;
            @Override public void sendMessage(Q message) {
                if (message instanceof SourceAuthorityMutationRequest input && input.hasCompactionPage()
                        && Files.isRegularFile(directory.resolve("armed"))) {
                    try {
                        var id = id(input);
                        if (id != null && Files.readAllLines(directory.resolve("target")).get(0).equals(id.table().toString())) {
                            original = message;
                            request = input;
                            page = id;
                        }
                    } catch (IOException invalid) { throw new UncheckedIOException(invalid); }
                }
                super.sendMessage(message);
            }
            @Override public void start(Listener<S> listener, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    @Override public void onMessage(S message) {
                        Page id = page;
                        if (id != null && message instanceof SourceAuthorityMutationResponse response && response.hasReceipt()) {
                            var receipt = response.getReceipt();
                            if (receipt.hasCompactionPageSha256() && receipt.getAppliedRevision() > 0
                                    && receipt.getOperationId().equals(request.getOperationId())
                                    && receipt.getIntentSha256().equals(request.getIntentSha256())
                                    && receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())) {
                                String name = "confirmed-" + id.run() + "-" + id.ordinal() + "-" + id.action();
                                if (covered.add(name)) {
                                    // Replay exactly once on the same authenticated channel and original absolute deadline.
                                    // Start on a separate thread, never from the callback dispatcher that must receive its ACK.
                                    Thread worker = new Thread(() -> {
                                        var replay = ClientCalls.blockingUnaryCall(channel, method, options, original);
                                        if (!(replay instanceof SourceAuthorityMutationResponse answer) || !answer.hasReceipt()
                                                || !receipt.equals(answer.getReceipt())) {
                                            throw new IllegalStateException("Exact confirmed Paimon page received a different receipt");
                                        }
                                        try {
                                            Path temp = Files.createTempFile(directory, "page-replay-", ".part");
                                            Files.write(temp, List.of(id.table().toString(), Long.toString(id.epoch()),
                                                    Long.toString(receipt.getAppliedRevision()),
                                                    HexFormat.of().formatHex(receipt.getCompactionPageSha256().toByteArray())));
                                            Files.move(temp, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE);
                                        } catch (IOException failed) { throw new UncheckedIOException(failed); }
                                    }, "original-paimon-page-replay");
                                    worker.setDaemon(true);
                                    worker.start();
                                }
                            }
                        }
                        super.onMessage(message);
                    }
                }, headers);
            }
        };
    }

    private static Page id(SourceAuthorityMutationRequest request) throws IOException {
        var body = request.getCompactionPage();
        if (body.getSchemaVersion() != 1 || body.getKind() != SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE
                || body.getCanonicalOriginalBody().size() > 64*1024) return null;
        try (var in = new DataInputStream(body.getCanonicalOriginalBody().newInput())) {
            for (int i=0;i<3;i++) in.skipNBytes(in.readUnsignedShort());
            in.skipNBytes(8+32+8);
            int action=in.readUnsignedByte();
            if (action != 1 && action != 3) return null;
            var table = new UUID(in.readLong(),in.readLong());
            var run = new UUID(in.readLong(),in.readLong());
            long epoch=in.readLong(), ordinal=in.readLong();
            if (epoch<=0 || ordinal<0) throw new IOException("Invalid committed page identity");
            return new Page(table,run,epoch,ordinal,action);
        }
    }
}
