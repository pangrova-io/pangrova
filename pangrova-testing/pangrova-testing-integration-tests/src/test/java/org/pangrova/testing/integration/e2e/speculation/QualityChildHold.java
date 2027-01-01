package org.pangrova.testing.integration.e2e.speculation;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/** The first actual read child must be admitted before a different child of the same original parent is held. */
final class QualityChildHold implements ClientInterceptor {
    private record First(String token, String parent, long fence, String tenant, String child) {}
    private final Path directory;
    private final AtomicReference<First> first = new AtomicReference<>();

    QualityChildHold(Path directory) { this.directory = directory; }

    @Override public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method,
            CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            private ExecutionOwnerMutationRequest original;
            private First candidate;

            @Override public void start(Listener<S> listener, io.grpc.Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    @Override public void onMessage(S response) {
                        if (candidate != null && response instanceof ExecutionOwnerMutationResponse reply
                                && reply.hasReceipt() && reply.getReceipt().hasAnchor()
                                && reply.getReceipt().getAnchor().hasAnchor()
                                && reply.getReceipt().getAnchor().getAnchor().getExecutionId().equals(candidate.child())
                                && reply.getReceipt().getOperationId().equals(original.getOperationId())
                                && reply.getReceipt().getIntentSha256().equals(original.getIntentSha256())) {
                            first.compareAndSet(null, candidate);
                        }
                        super.onMessage(response);
                    }
                }, headers);
            }

            @Override public void sendMessage(Q message) {
                var arm = directory.resolve("quality-arm");
                if (message instanceof ExecutionOwnerMutationRequest request && request.hasAcquireQualityRead()
                        && Files.isRegularFile(arm)) {
                    try {
                        String token = UUID.fromString(Files.readString(arm)).toString();
                        var child = request.getAcquireQualityRead();
                        if (child.getParentExecutionId().isBlank() || !child.hasParentFencingToken()
                                || child.getParentFencingToken() <= 0 || child.getTenantId().isBlank()) {
                            throw new IOException("Invalid original quality child authority");
                        }
                        var seen = first.get();
                        if (seen != null && !seen.token().equals(token)) {
                            first.compareAndSet(seen, null);
                            seen = first.get();
                        }
                        if (seen == null) {
                            candidate = new First(token, child.getParentExecutionId(), child.getParentFencingToken(),
                                    child.getTenantId(), request.getExecutionId());
                            original = request;
                        } else if (seen.token().equals(token)
                                && seen.parent().equals(child.getParentExecutionId())
                                && seen.fence() == child.getParentFencingToken()
                                && seen.tenant().equals(child.getTenantId())
                                && !seen.child().equals(request.getExecutionId())) {
                            var marker = directory.resolve("second-" + token);
                            if (Files.notExists(marker)) {
                                var temp = Files.createTempFile(directory, "quality-original-", ".tmp");
                                Files.write(temp, List.of(seen.parent(), seen.child(), request.getExecutionId()));
                                Files.move(temp, marker, StandardCopyOption.ATOMIC_MOVE);
                            }
                            if (!Files.readAllLines(marker).equals(List.of(seen.parent(), seen.child(), request.getExecutionId()))) {
                                throw new IOException("Original second child changed");
                            }
                            long started = System.nanoTime();
                            while (Files.isRegularFile(arm) && token.equals(Files.readString(arm))) {
                                if (System.nanoTime() - started >= Duration.ofMinutes(1).toNanos()) {
                                    throw Status.DEADLINE_EXCEEDED.withDescription("Quality sample gate was not released")
                                            .asRuntimeException();
                                }
                                try { Thread.sleep(20); }
                                catch (InterruptedException stopped) {
                                    Thread.currentThread().interrupt();
                                    throw Status.CANCELLED.withCause(stopped).asRuntimeException();
                                }
                            }
                        }
                    } catch (IOException failure) {
                        super.cancel("Original quality child test gate", failure);
                        throw new UncheckedIOException(failure);
                    }
                }
                super.sendMessage(message);
            }
        };
    }
}
