package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** Only the armed test SELECT is paused before its second raw read; never manufacture a Meta reply. */
public final class PaimonOriginalReadFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.paimon-original-read";

    private PaimonOriginalReadFixtureMain() {}

    public static void main(String[] args) throws IOException {
        var root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        ProcessMutationFaults.install(new OriginalReadHold(root));
        PangrovaCoordinatorMain.main(args);
    }

    private static final class OriginalReadHold implements ClientInterceptor {
        private final Path root;
        // One isolated Coordinator per assertion; first empty observation -> one revalidation -> release.
        private final AtomicInteger step = new AtomicInteger();

        OriginalReadHold(Path root) { this.root = root; }

        @Override public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method,
                CallOptions options, Channel channel) {
            return new SimpleForwardingClientCall<>(channel.newCall(method, options)) {
                private volatile boolean first;
                @Override public void start(Listener<S> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        @Override public void onMessage(S reply) {
                            if (first && reply instanceof ReadManagedIcebergCatalogResponse answer
                                    && answer.hasObservation() && answer.getObservation().hasPaimonSchema()) {
                                var cut = answer.getObservation();
                                var schema = cut.getPaimonSchema();
                                if (schema.getRawRead() && !schema.hasPublication()
                                        && schema.getTableUuid().size() == 16 && schema.getSchemaSha256().size() == 32
                                        && cut.getApplied().getIndex() > 0) {
                                    try {
                                        marker("observed", List.of(Long.toString(ProcessHandle.current().pid()),
                                                Long.toString(cut.getApplied().getIndex()),
                                                HexFormat.of().formatHex(schema.getTableUuid().toByteArray()),
                                                HexFormat.of().formatHex(schema.getSchemaSha256().toByteArray())));
                                        step.compareAndSet(1, 2);
                                    } catch (IOException failure) {
                                        throw new UncheckedIOException(failure);
                                    }
                                }
                            }
                            super.onMessage(reply);
                        }
                    }, headers);
                }
                @Override public void sendMessage(Q message) {
                    if (message instanceof ReadManagedIcebergCatalogRequest request
                            && Files.isRegularFile(root.resolve("armed")) && matches(request)) {
                        if (step.compareAndSet(0, 1)) {
                            first = true;
                        } else if (step.compareAndSet(2, 3)) {
                            try {
                                marker("held", List.of(Long.toString(ProcessHandle.current().pid())));
                                long start = System.nanoTime();
                                while (Files.isRegularFile(root.resolve("armed"))) {
                                    if (System.nanoTime() - start >= Duration.ofSeconds(60).toNanos()) {
                                        throw new IOException("Original Paimon read was not released");
                                    }
                                    Thread.sleep(10);
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException("Interrupted original Paimon read", interrupted);
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                        }
                    }
                    super.sendMessage(message);
                }
            };
        }

        private static boolean matches(ReadManagedIcebergCatalogRequest request) {
            var query = request.getPaimonSchema();
            return request.hasPaimonSchema() && request.getTenant().equals(ProcessSecurityAuthority.TENANT)
                    && request.getPrincipal().equals(ProcessSecurityAuthority.USER) && request.getCatalog().equals("lake")
                    && query.getNamespace().equals("db") && query.getTable().equals("docs") && query.getForRead()
                    && !query.getForAppend() && !query.getForAlter() && query.getRetainedSnapshot() == 0;
        }

        private void marker(String name, List<String> fields) throws IOException {
            var temporary = Files.createTempFile(root, name + "-", ".tmp");
            Files.write(temporary, fields);
            Files.move(temporary, root.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        }
    }
}
