package org.pangrova.metastore.client;

import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.TlsChannelCredentials;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Long-lived authenticated private Meta channel; no cache, arbitrary redirect or alternate backend. */
@Internal
public final class MetaClient implements AutoCloseable {
    private final MetaClientConfig config;
    private final ManagedChannel channel;
    private final CurrentAnchorClient anchorClient;
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates one channel for the verified directory-selected endpoint. */
    public MetaClient(MetaClientConfig config) {
        this.config = Objects.requireNonNull(config);
        try {
            var credentials = TlsChannelCredentials.newBuilder()
                    .trustManager(MetaPeerTrust.create(config))
                    .keyManager(config.certificateChain().toFile(), config.privateKey().toFile())
                    .build();
            channel = Grpc.newChannelBuilderForAddress(config.hostname(), config.port(), credentials)
                    .disableRetry().build();
        } catch (Exception failure) {
            throw new IllegalArgumentException("Failed to initialize authenticated Meta endpoint", failure);
        }
        anchorClient = new CurrentAnchorClient(channel);
    }

    /** Returns only an authoritative live anchor or authoritative no-live observation; failures throw. */
    public Optional<ExecutionAnchor> readCurrentExecutionAnchor(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        if (closed.get() || !config.matches(route)) {
            throw new IllegalStateException("Meta endpoint is closed or not the exact directory group");
        }
        return anchorClient.read(route, executionId, deadline, minimumRevision);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
