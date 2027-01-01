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
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.ByteArrayInputStream;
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

/** Test-only scheduling boundary: both original SQL creates have real foreground owners and immutable native seeds. */
public final class PaimonRegistrationFixtureMain {
    static final String DIRECTORY = "pangrova.test.paimon-registration";
    private PaimonRegistrationFixtureMain() {}

    public static void main(String[] args) throws IOException {
        var directory = Path.of(System.getProperty(DIRECTORY)).toRealPath();
        ProcessMutationFaults.install(new Boundary(directory));
        PangrovaCoordinatorMain.main(args);
    }

    private record Original(String label, String query, long fence, String uuid, ByteString seed,
            ByteString declaration, ByteString acceptance) {
        static Original from(SourceAuthorityMutationRequest request) throws IOException {
            var body = request.getPaimonCreate().getCanonicalOriginalBody().toByteArray();
            try (var input = new DataInputStream(new ByteArrayInputStream(body))) {
                var query = UUID.fromString(text(input)).toString();
                text(input); text(input);
                long fence = input.readLong();
                input.skipNBytes(32);
                long enrollment = input.readLong();
                var accepted = ByteString.copyFrom(bytes(input, 32));
                var tenant = text(input);
                var actor = text(input);
                long auth = input.readLong();
                int declarationStart = body.length - input.available();
                var tableTenant = text(input);
                var catalog = text(input);
                var schema = text(input);
                var table = text(input);
                if (!catalog.equals("lake") || !schema.equals("db") || !table.equals("docs")) return null;
                text(input);
                long revision = input.readLong();
                var uuid = new UUID(input.readLong(), input.readLong());
                text(input);
                input.skipNBytes(32);
                input.skipNBytes(input.readUnsignedShort());
                input.skipNBytes(32);
                var seed = ByteString.copyFrom(bytes(input, 32));
                var principal = text(input);
                var owner = text(input);
                int declarationEnd = body.length - input.available();
                var json = bytes(input, input.readUnsignedShort());
                var hash = Sha256Digests.sha256();
                if (input.available() != 0 || revision <= 0 || fence <= 0 || auth <= 0 || enrollment <= 0
                        || !tenant.equals(ProcessSecurityAuthority.TENANT) || !tenant.equals(tableTenant)
                        || !actor.equals(ProcessSecurityAuthority.USER) || !principal.equals(actor) || !owner.equals(query)
                        || !seed.equals(ByteString.copyFrom(hash.digest(json)))) {
                    throw new IOException("Paimon CREATE did not carry the original signed scope and native schema");
                }
                // Do not link the isolated provider SDK into the Coordinator application classloader.
                // Only the independently opened native catalog in the client owns semantic row decoding.
                var fields = new ObjectMapper().readTree(json).path("fields");
                if (!fields.isArray() || fields.size() != 2 || !"id".equals(fields.get(0).path("name").textValue())) return null;
                String label = fields.get(1).path("name").textValue();
                if (!"first_value".equals(label) && !"second_value".equals(label)) return null;
                hash.update("PANGROVA-META-PAIMON-DECLARATION-V17\0".getBytes(StandardCharsets.US_ASCII));
                hash.update(body, declarationStart, declarationEnd - declarationStart);
                return new Original(label, query, fence, uuid.toString(), seed,
                        ByteString.copyFrom(hash.digest()), accepted);
            }
        }

        List<String> lines(SourceAuthorityMutationRequest request) {
            return List.of(query, Long.toString(fence), uuid, hex(seed), hex(declaration), hex(acceptance),
                    hex(request.getOperationId()), hex(request.getIntentSha256()));
        }

        private static String text(DataInputStream input) throws IOException {
            return new String(bytes(input, input.readUnsignedShort()), StandardCharsets.UTF_8);
        }

        private static byte[] bytes(DataInputStream input, int size) throws IOException {
            if (size == 0 || size > input.available()) throw new IOException("Truncated original CREATE");
            return input.readNBytes(size);
        }

        private static String hex(ByteString digest) {
            return HexFormat.of().formatHex(digest.toByteArray());
        }
    }

    private record Boundary(Path directory) implements ClientInterceptor {
        @Override public <Q,S> ClientCall<Q,S> interceptCall(MethodDescriptor<Q,S> method,
                CallOptions options, Channel channel) {
            return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
                private volatile SourceAuthorityMutationRequest request;
                private volatile Original original;

                @Override public void start(Listener<S> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        @Override public void onMessage(S message) {
                            if (original != null && message instanceof SourceAuthorityMutationResponse response
                                    && response.hasReceipt()) {
                                var receipt = response.getReceipt();
                                if (!receipt.hasPaimonCreate() || receipt.getAppliedRevision() <= 0
                                        || !receipt.getOperationId().equals(request.getOperationId())
                                        || !receipt.getIntentSha256().equals(request.getIntentSha256())
                                        || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline())
                                        || !receipt.getPaimonCreate().getDeclarationSha256().equals(original.declaration())) {
                                    throw new IllegalStateException("Original declaration receipt changed in flight");
                                }
                                marker(original.label() + ".committed", List.of(original.query(), Original.hex(original.declaration()),
                                        Long.toString(receipt.getAppliedRevision())));
                            }
                            if (original != null && message instanceof SourceAuthorityMutationResponse response
                                    && response.hasUnavailable()) {
                                marker(original.label() + ".declined", List.of(original.query(),
                                        Original.hex(request.getIntentSha256()), response.getUnavailable().getReason().name()));
                            }
                            super.onMessage(message);
                        }
                    }, headers);
                }

                @Override public void sendMessage(Q message) {
                    try {
                        if (message instanceof SourceAuthorityMutationRequest mutation && mutation.hasPaimonCreate()
                                && Files.isRegularFile(directory.resolve("armed"))) {
                            original = Original.from(mutation);
                            if (original != null) {
                                request = mutation;
                                marker(original.label() + ".arrived", original.lines(request));
                                long started = System.nanoTime();
                                while (!Files.isRegularFile(directory.resolve(original.label() + ".release"))) {
                                    if (System.nanoTime() - started >= Duration.ofSeconds(55).toNanos()) {
                                        throw new IOException("Original CREATE was not released at the authored boundary");
                                    }
                                    Thread.sleep(10);
                                }
                            }
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Interrupted at original CREATE", interrupted);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    super.sendMessage(message);
                }
            };
        }

        private void marker(String name, List<String> fields) {
            try {
                var temporary = Files.createTempFile(directory, name, ".part");
                Files.write(temporary, fields);
                Files.move(temporary, directory.resolve(name), StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
