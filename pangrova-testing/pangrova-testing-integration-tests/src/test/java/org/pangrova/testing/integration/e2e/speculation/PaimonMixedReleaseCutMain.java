package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.client.TrainingDatasetClient;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Stop the predecessor at the first real committed member ACK. No write, clock advance or synthetic response. */
public final class PaimonMixedReleaseCutMain {
    static final String DIRECTORY = "pangrova.test.paimon-mixed-release";
    private PaimonMixedReleaseCutMain() {}

    public static void main(String[] args) throws Exception {
        var directory = Path.of(System.getProperty(DIRECTORY)).toRealPath();
        var frozen = new AtomicBoolean();
        ProcessMutationFaults.install(new ClientInterceptor() {
            @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method, CallOptions options,
                    Channel channel) {
                return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
                    private volatile ByteString row;
                    private volatile SourceAuthorityMutationRequest original;

                    @Override public void sendMessage(Q message) {
                        if (frozen.get()) awaitTermination();
                        if ((Files.isRegularFile(directory.resolve("observe")))
                                && message instanceof SourceAuthorityMutationRequest mutation && mutation.hasTrainingDataset()) {
                            var candidate = candidate(mutation.getTrainingDataset().getCanonicalOriginalBody());
                            if (candidate != null) {
                                original = mutation;
                                row = candidate;
                            }
                        }
                        super.sendMessage(message);
                    }

                    @Override public void start(Listener<S> listener, Metadata headers) {
                        super.start(new SimpleForwardingClientCallListener<>(listener) {
                            @Override public void onMessage(S message) {
                                if (row != null && message instanceof SourceAuthorityMutationResponse response && response.hasReceipt()) {
                                    var receipt = response.getReceipt();
                                    if (!receipt.getOperationId().equals(original.getOperationId())
                                            || !receipt.getIntentSha256().equals(original.getIntentSha256())
                                            || !receipt.getTrainingDatasetSha256().equals(original.getOperationId())
                                            || !receipt.hasOriginalDeadline() || !receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                                            || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() <= 0) throw new IllegalStateException("Unmatched original Dataset ACK");
                                    var observed = TrainingDatasetClient.decodeExactRow(row);
                                    var ledger = ledger(observed);
                                    if (observed.control().stage() == 0) {
                                        var first = observed.holds().get(0).phase();
                                        var second = observed.holds().get(1).phase();
                                        if (first == TrainingDatasetClient.Phase.INTENDED && second == TrainingDatasetClient.Phase.INTENDED)
                                            save(directory, "reserved.row", row);
                                        if (first == TrainingDatasetClient.Phase.PINNED && second != TrainingDatasetClient.Phase.PINNED)
                                            save(directory, "one-pin.row", row);
                                        if (first == TrainingDatasetClient.Phase.PINNED && second == TrainingDatasetClient.Phase.PINNED)
                                            save(directory, "both-pins.row", row);
                                    }
                                    int released = ledger.path("released").size();
                                    if (released == 1 && originalHalf(observed, ledger) && Files.isRegularFile(directory.resolve("armed"))
                                            && frozen.compareAndSet(false, true)) {
                                        save(directory, "half.row", row);
                                        awaitTermination();
                                    } else if (released == 2 && observed.control().stage() == 6
                                            && Files.isRegularFile(directory.resolve("half.row"))) {
                                        save(directory, "final.row", row);
                                    }
                                }
                                super.onMessage(message);
                            }
                        }, headers);
                    }
                };
            }
        });
        PangrovaCoordinatorMain.main(args);
    }

    // A pre-existing, positive Dataset CAS, with no attached job/physical-drain mutation.
    // Read only this business row; the production decoder verifies its complete canonical bytes.
    private static ByteString candidate(ByteString body) {
        try (var in = new DataInputStream(body.newInput())) {
            in.skipNBytes(32);
            if (in.readLong() < 1) return null;
            for (int i = 0; i < 2; i++) in.skipNBytes(in.readUnsignedShort());
            if (in.readLong() < 1 || in.readLong() < 1 || in.available() < 2) return null;
            var row = ByteString.copyFrom(in.readNBytes(in.available() - 1));
            if (in.readUnsignedByte() != 0) return null;
            var decoded = TrainingDatasetClient.decodeExactRow(row);
            var key = decoded.key();
            if (!key.catalog().equals("spec_catalog") || !key.schema().equals("default")
                    || !key.dataset().equals("paimon_dataset") || key.version() != 1
                    || !key.tenant().equals(ProcessSecurityAuthority.TENANT)
                    || !decoded.principal().equals(ProcessSecurityAuthority.USER)
                    || decoded.holds().size() != 2) return null;
            var holds=decoded.holds();
            if (!holds.get(0).source().equals("ice_source.default.paimon_dataset_labels")
                    || !holds.get(1).source().equals("lake.db.docs") || holds.get(1).paimon().isEmpty()) return null;
            return row;
        } catch (IOException malformed) {
            throw new UncheckedIOException(malformed);
        }
    }

    private static JsonNode ledger(TrainingDatasetClient.Row row) {
        if (row.control().records().isEmpty()) return JsonMapperFactory.shared().createObjectNode();
        try {
            return JsonMapperFactory.shared().readTree(row.control().records().toByteArray());
        } catch (IOException malformed) {
            throw new UncheckedIOException(malformed);
        }
    }

    private static String icebergOwner(TrainingDatasetClient.Row row) {
        // Native Iceberg tag owners need not carry a generated-Iceberg artifact extension.
        try {
            var first = JsonMapperFactory.shared().readTree(row.document().toByteArray()).path("holds").get(0);
            var source = first.path("source");
            var owner = first.path("owner").asText();
            if (!source.path("id").asText().equals(row.holds().get(0).source())
                    || !source.path("format").asText().equals("ICEBERG") || owner.isBlank()) {
                throw new IllegalStateException("Unmatched original Iceberg Dataset member");
            }
            return owner;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static boolean originalHalf(TrainingDatasetClient.Row row, JsonNode ledger) {
        var ice=icebergOwner(row);
        var paimon=row.holds().get(1).paimon().orElseThrow().owner();
        var claims=ledger.path("claims");
        return row.control().stage() == 5 && !ice.equals(paimon) && claims.size() == 2 && claims.has(ice)
                && claims.has(paimon) && ledger.path("released").size() == 1
                && ledger.path("released").get(0).asText().equals(ice);
    }

    static void requireRecovered(Path directory) throws IOException {
        var half = TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(Files.readAllBytes(directory.resolve("half.row"))));
        var after = TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(Files.readAllBytes(directory.resolve("final.row"))));
        var reserved = original(directory, "reserved.row");
        var one = original(directory, "one-pin.row");
        var two = original(directory, "both-pins.row");
        if (!reserved.document().equals(half.document()) || !one.document().equals(half.document())
                || !two.document().equals(half.document()) || !two.holds().equals(half.holds())
                || !java.util.List.of(reserved, one, two).stream().allMatch(value ->
                        value.key().equals(half.key()) && value.principal().equals(half.principal())
                                && value.intent().equals(half.intent()))) {
            throw new IllegalStateException("Lost original per-member acquisition or publication identity");
        }
        var first = ledger(half);
        var last = ledger(after);
        var released = new java.util.HashSet<String>();
        last.path("released").forEach(owner -> released.add(owner.asText()));
        if (!originalHalf(half, first) || after.control().stage() != 6 || !half.key().equals(after.key())
                || !half.document().equals(after.document()) || !half.holds().equals(after.holds())
                || !first.path("claims").equals(last.path("claims")) || !released.equals(java.util.Set.of(
                        icebergOwner(half), half.holds().get(1).paimon().orElseThrow().owner()))) {
            throw new IllegalStateException("Successor did not finish the unchanged pending original member claim");
        }
    }

    private static TrainingDatasetClient.Row original(Path directory, String name) throws IOException {
        return TrainingDatasetClient.decodeExactRow(ByteString.copyFrom(Files.readAllBytes(directory.resolve(name))));
    }

    private static void save(Path directory, String name, ByteString value) {
        try {
            var temporary = Files.createTempFile(directory, "original-", ".row");
            Files.write(temporary, value.toByteArray());
            Files.move(temporary, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static void awaitTermination() {
        try {
            new CountDownLatch(1).await(Duration.ofMinutes(2).toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        throw new IllegalStateException("Original predecessor not terminated within the fixture bound");
    }
}
