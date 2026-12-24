package org.pangrova.metastore.client;

import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.TlsChannelCredentials;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;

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
    private final RegistryClient registryClient;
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
                    .disableRetry().maxInboundMessageSize(RegistryClient.MAX_CHANNEL_MESSAGE_BYTES).build();
        } catch (Exception failure) {
            throw new IllegalArgumentException("Failed to initialize authenticated Meta endpoint", failure);
        }
        anchorClient = new CurrentAnchorClient(channel);
        registryClient = new RegistryClient(channel);
    }

    /** Returns only an authoritative live anchor or authoritative no-live observation; failures throw. */
    public Optional<ExecutionAnchor> readCurrentExecutionAnchor(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        requireRoute(route);
        return anchorClient.read(route, executionId, deadline, minimumRevision);
    }

    /** Produces the original exact typed Worker intent digest, never an actor credential. */
    public WorkerMutationRequest prepareWorkerMutation(MetaRoute route, WorkerMutationRequest request) {
        requireRoute(route);
        return registryClient.prepareMutation(route, request);
    }

    /** One typed original mutation; unknown responses are not retried. */
    public WorkerMutationResponse mutateWorker(MetaRoute route, WorkerMutationRequest request) {
        requireRoute(route);
        return registryClient.mutate(route, request);
    }

    /** Resolves the exact original durable receipt, never repeats a mutation. */
    public ResolveWorkerOperationResponse resolveWorkerOperation(MetaRoute route,
                                                                 ResolveWorkerOperationRequest request) {
        requireRoute(route);
        return registryClient.resolve(route, request);
    }

    /** Reads one exact original Worker identity through the selected authority. */
    public GetWorkerResponse getWorker(MetaRoute route, GetWorkerRequest request) {
        requireRoute(route);
        return registryClient.get(route, request);
    }

    /** Starts one bounded server-owned fixed-cut roster. */
    public RegistryListSession listWorkers(MetaRoute route, ListWorkersRequest request, int maxRosterMembers) {
        requireRoute(route);
        return registryClient.list(route, request, maxRosterMembers);
    }

    /** Opens one bounded direct Watch stream from the exact server-issued cursor. */
    public RegistryWatchSession watchWorkers(MetaRoute route, WatchWorkersRequest request) {
        requireRoute(route);
        return registryClient.watch(route, request);
    }

    public RegistryDiscovery registryDiscovery(MetaRoute route, int pageMembers, int pageBytes, int maxRoster,
                                                 long maxStaticBytes, java.time.Duration maxViewLifetime) {
        requireRoute(route);
        return new RegistryDiscovery(this, route, pageMembers, pageBytes, maxRoster, maxStaticBytes, maxViewLifetime);
    }

    public WorkerMembershipSession workerMembership(MetaRoute route,
            org.pangrova.protocol.meta.v1.WorkerRegistration registration, java.time.Duration lease) {
        requireRoute(route);
        return new WorkerMembershipSession(this, route, registration, lease);
    }

    /** The dedicated provider reverse port uses the sole authenticated selected channel. */
    public MetaBackupAuthorityClient backupAuthority(MetaRoute route, String logicalId, String processIncarnation) {
        requireRoute(route);
        return new MetaBackupAuthorityClient(channel, route, logicalId, processIncarnation);
    }

    /** Sole original source catalog authority through this authenticated channel. */
    public SourceCatalogAuthorityClient sourceCatalogAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceCatalogAuthorityClient(channel, route);
    }

    /** Sole current AuthenticationIssuer source authority through this authenticated channel. */
    public SourceIssuerAuthorityClient sourceIssuerAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceIssuerAuthorityClient(channel, route);
    }

    private void requireRoute(MetaRoute route) {
        if (closed.get() || !config.matches(route)) {
            throw new IllegalStateException("Meta endpoint is closed or not the exact directory group");
        }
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
