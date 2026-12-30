package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Observe the real sealed PUBLISH at the original client boundary. No synthetic replies or submit/retry path. */
public final class PaimonSealedTakeoverFixtureMain {
    static final String DIRECTORY = "pangrova.test.paimon-sealed-takeover";
    private PaimonSealedTakeoverFixtureMain() {}

    public static void main(String[] args) throws IOException {
        var root = Path.of(System.getProperty(DIRECTORY)).toRealPath();
        ProcessMutationFaults.install(new Boundary(root), new PaimonConfirmedPageReplay(root));
        PangrovaCoordinatorMain.main(args);
    }

    record Cut(UUID table, UUID run, long originalEpoch, String originalFingerprint, long snapshot, String preparedProof,
            String incarnation, long executionFence, long successorEpoch, UUID successorAttempt, long pid) {
        private List<String> lines() {
            return List.of(table.toString(), run.toString(), Long.toString(originalEpoch), originalFingerprint,
                    Long.toString(snapshot), preparedProof, incarnation, Long.toString(executionFence),
                    Long.toString(successorEpoch), successorAttempt.toString(), Long.toString(pid));
        }
        static Cut read(Path marker) throws IOException {
            var s = Files.readAllLines(marker);
            if (s.size() != 11) throw new IOException("Incomplete Paimon cut");
            return new Cut(UUID.fromString(s.get(0)), UUID.fromString(s.get(1)), Long.parseLong(s.get(2)), s.get(3),
                    Long.parseLong(s.get(4)), s.get(5), s.get(6), Long.parseLong(s.get(7)), Long.parseLong(s.get(8)),
                    UUID.fromString(s.get(9)), Long.parseLong(s.get(10)));
        }
    }

    private record Boundary(Path directory) implements ClientInterceptor {
        @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,
                CallOptions options, Channel channel) {
            return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
                private volatile SourceAuthorityMutationRequest original;
                private volatile Cut selected;
                @Override public void start(Listener<S> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        @Override public void onMessage(S reply) {
                            var cut = selected;
                            var request = original;
                            if (cut != null && cut.successorEpoch() > cut.originalEpoch()
                                    && reply instanceof SourceAuthorityMutationResponse answer && answer.hasReceipt()) {
                                var receipt = answer.getReceipt();
                                var hash = Sha256Digests.sha256();
                                hash.update("PANGROVA-META-COMPACTION-PAGE-V17\0".getBytes(StandardCharsets.US_ASCII));
                                request.getCompactionPage().getCanonicalOriginalBody().asReadOnlyByteBufferList()
                                        .forEach(hash::update);
                                if (!request.getOperationId().equals(receipt.getOperationId())
                                        || !request.getIntentSha256().equals(receipt.getIntentSha256())
                                        || !request.getAbsoluteDeadline().equals(receipt.getOriginalDeadline())
                                        || receipt.getAppliedRevision() <= 0 || !receipt.hasCompactionPageSha256()
                                        || !receipt.getCompactionPageSha256().equals(com.google.protobuf.ByteString.copyFrom(hash.digest()))) {
                                    throw new IllegalStateException("The real Paimon successor receipt differs from the original request");
                                }
                                marker("published", cut);
                            }
                            super.onMessage(reply);
                        }
                    }, headers);
                }
                @Override public void sendMessage(Q message) {
                    try {
                        if (message instanceof SourceAuthorityMutationRequest request && request.hasCompactionPage()
                                && Files.isRegularFile(directory.resolve("target"))) {
                            var cut = publication(request);
                            if (cut != null && Files.readAllLines(directory.resolve("target"))
                                    .equals(List.of(cut.table().toString(), Long.toString(cut.snapshot())))) {
                                original = request;
                                selected = cut;
                                if (cut.successorEpoch() == 0 && Files.isRegularFile(directory.resolve("armed"))) {
                                    marker("held", cut);
                                    var start = System.nanoTime();
                                    // The parent force-kills this JVM here; do not ever forward an armed original on timeout.
                                    while (Files.isRegularFile(directory.resolve("armed"))) {
                                        if (System.nanoTime() - start > Duration.ofSeconds(120).toNanos()) {
                                            throw new IOException("Original predecessor was not terminated before publication");
                                        }
                                        Thread.sleep(20);
                                    }
                                    throw new IOException("Armed predecessor cannot publish after the handoff");
                                }
                            }
                        }
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Interrupted at original Paimon publish", interrupted);
                    }
                    super.sendMessage(message);
                }
            };
        }
        private void marker(String name, Cut cut) {
            try {
                var temp = Files.createTempFile(directory, name, ".part");
                Files.write(temp, cut.lines());
                Files.move(temp, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) { throw new UncheckedIOException(e); }
        }
    }

    private static Cut publication(SourceAuthorityMutationRequest request) throws IOException {
        var envelope = request.getCompactionPage();
        if (envelope.getSchemaVersion() != 1 || envelope.getKind() != SourceIntentKind.SOURCE_INTENT_KIND_COMPACTION_PAGE_VALUE
                || envelope.getCanonicalOriginalBody().size() > 32768) return null;
        try (var in = new DataInputStream(envelope.getCanonicalOriginalBody().newInput())) {
            String execution = text(in);
            text(in);
            String incarnation = text(in);
            long fence = in.readLong();
            in.skipNBytes(32); // The mTLS certificate is not test output.
            long enrollment = in.readLong();
            if (in.readUnsignedByte() != 9) return null;
            UUID table = uuid(in), run = uuid(in);
            long epoch = in.readLong(), page = in.readLong();
            String original = digest(in);
            long snapshot = in.readLong();
            if (in.readUnsignedByte() != 3) return null; // PUBLISH, never SKIP or an unfinished writer.
            String proof = digest(in);
            boolean successor = in.readBoolean();
            long nextEpoch = successor ? in.readLong() : 0;
            UUID attempt = successor ? uuid(in) : new UUID(0, 0);
            if (!execution.equals(run.toString()) || epoch <= 0 || fence <= 0 || enrollment <= 0 || snapshot <= 0
                    || page != 0 || in.read() != -1 || successor && (nextEpoch <= epoch || attempt.equals(new UUID(0, 0)))) {
                throw new IOException("Foreign Paimon PUBLISH owner or source key");
            }
            return new Cut(table, run, epoch, original, snapshot, proof, incarnation, fence,
                    nextEpoch, attempt, ProcessHandle.current().pid());
        }
    }
    private static UUID uuid(DataInputStream in) throws IOException { return new UUID(in.readLong(),in.readLong()); }
    private static String text(DataInputStream in) throws IOException {
        int bytes = in.readUnsignedShort();
        if (bytes < 1 || bytes > 4096) throw new IOException("Invalid Paimon owner field");
        byte[] data = new byte[bytes];
        in.readFully(data);
        return new String(data, StandardCharsets.UTF_8);
    }
    private static String digest(DataInputStream in) throws IOException {
        byte[] hash = new byte[32];
        in.readFully(hash);
        if (java.util.Arrays.equals(hash, new byte[32])) throw new IOException("Empty Paimon fingerprint");
        return HexFormat.of().formatHex(hash);
    }
}
