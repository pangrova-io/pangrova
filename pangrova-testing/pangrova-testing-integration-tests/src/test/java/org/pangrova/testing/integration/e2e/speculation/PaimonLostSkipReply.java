package org.pangrova.testing.integration.e2e.speculation;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.digest;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.text;
import static org.pangrova.testing.integration.e2e.speculation.PaimonSealedTakeoverFixtureMain.uuid;

/** Discard one confirmed SKIP response after the real server committed it. Its status lookup is never intercepted or synthesized. */
final class PaimonLostSkipReply implements ClientInterceptor {
    private final Path directory;
    private final AtomicReference<SourceAuthorityMutationRequest> sent = new AtomicReference<>();
    private final AtomicReference<SourceAuthorityMutationReceipt> committed = new AtomicReference<>();
    PaimonLostSkipReply(Path directory) { this.directory = directory; }

    @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method, CallOptions options, Channel channel) {
        return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
            private List<String> identity;
            private boolean lookup;
            private boolean dropped;

            @Override public void sendMessage(Q message) {
                try {
                    if (Files.isRegularFile(directory.resolve("skip-target"))) {
                        if (message instanceof SourceAuthorityMutationRequest request && request.hasCompactionPage()) {
                            identity = skip(request);
                            if (identity != null && !sent.compareAndSet(null, request)) {
                                throw new AssertionError("Paimon SKIP was submitted more than once");
                            }
                        } else if (message instanceof ResolveSourceAuthorityRequest status &&
                                status.getOriginal().equals(sent.get())) {
                            identity = skip(status.getOriginal());
                            lookup = identity != null;
                        }
                    }
                } catch (IOException failure) { throw new UncheckedIOException(failure); }
                super.sendMessage(message);
            }

            @Override public void start(Listener<S> delegate, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(delegate) {
                    @Override public void onMessage(S result) {
                        try {
                            if (identity != null && !lookup && result instanceof SourceAuthorityMutationResponse reply && reply.hasReceipt()) {
                                var request = sent.get();
                                var receipt = reply.getReceipt();
                                var hash = Sha256Digests.sha256();
                                hash.update("PANGROVA-META-COMPACTION-PAGE-V17\0".getBytes(StandardCharsets.US_ASCII));
                                hash.update(request.getCompactionPage().getCanonicalOriginalBody().asReadOnlyByteBuffer());
                                if (!request.getOperationId().equals(receipt.getOperationId())
                                        || !request.getIntentSha256().equals(receipt.getIntentSha256())
                                        || !request.getAbsoluteDeadline().equals(receipt.getOriginalDeadline())
                                        || receipt.getAppliedRevision() <= 0 || !receipt.hasCompactionPageSha256()
                                        || !receipt.getCompactionPageSha256().equals(ByteString.copyFrom(hash.digest()))
                                        || !committed.compareAndSet(null, receipt)) throw new AssertionError("Invalid original SKIP receipt");
                                marker("skip-sent", receipt);
                                dropped = true;
                                return;
                            } else if (lookup && result instanceof ResolveSourceAuthorityResponse reply && reply.hasReceipt()) {
                                if (!reply.getReceipt().equals(committed.get())) throw new AssertionError("SKIP resolution changed its receipt");
                                marker("skip-resolved", reply.getReceipt());
                            }
                        } catch (IOException failure) { throw new UncheckedIOException(failure); }
                        super.onMessage(result);
                    }
                    @Override public void onClose(Status status, Metadata trailers) {
                        super.onClose(dropped && status.isOk() ? Status.UNAVAILABLE.withDescription("Original SKIP reply lost") : status, trailers);
                    }
                }, headers);
            }

            private void marker(String label, SourceAuthorityMutationReceipt receipt) throws IOException {
                var lines = new java.util.ArrayList<>(identity);
                lines.add(HexFormat.of().formatHex(receipt.getOperationId().toByteArray()));
                lines.add(HexFormat.of().formatHex(receipt.getIntentSha256().toByteArray()));
                lines.add(Long.toString(receipt.getAppliedRevision()));
                Files.write(directory.resolve(label), lines, StandardOpenOption.CREATE_NEW);
            }
        };
    }

    private List<String> skip(SourceAuthorityMutationRequest request) throws IOException {
        var envelope = request.getCompactionPage();
        if (envelope.getSchemaVersion() != 1 || envelope.getKind() != SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE
                || envelope.getCanonicalOriginalBody().size() > 32768) return null;
        try (var in = new DataInputStream(envelope.getCanonicalOriginalBody().newInput())) {
            String execution = text(in);
            text(in); text(in);
            long fence = in.readLong(); in.skipNBytes(32); long member = in.readLong();
            if (in.readUnsignedByte() != 9) return null;
            var table = uuid(in); var run = uuid(in); long epoch = in.readLong(), page = in.readLong();
            digest(in); long snapshot = in.readLong();
            if (in.readUnsignedByte() != 4) return null;
            var expected = Files.readAllLines(directory.resolve("skip-target"));
            if (!expected.equals(List.of(table.toString(), Long.toString(snapshot))) || fence <= 0 || epoch <= 0
                    || page != 0 || snapshot <= 0 || member <= 0 || !execution.equals(run.toString())
                    || in.readUnsignedByte() != 0 || in.read() != -1) throw new IOException("SKIP was not the original empty first page");
            return List.of(table.toString(), run.toString(), Long.toString(snapshot), Long.toString(ProcessHandle.current().pid()));
        }
    }
}
