package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.GetWorkerResponse;
import org.pangrova.protocol.meta.v1.ListWorkersRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReadWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryResponse;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationResponse;
import org.pangrova.protocol.meta.v1.WatchWorkersRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.cert.CertificateFactory;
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
    private final ByteString actualLocalLeafSha256;
    private final AtomicBoolean closed = new AtomicBoolean();
    private ExecutionOwnerClient executionOwner;

    /** Creates one channel for the verified directory-selected endpoint. */
    public MetaClient(MetaClientConfig config) {
        this.config = Objects.requireNonNull(config);
        try {
            // Parse and install the exact same immutable PEM chain bytes.
            // The server leaf pin is separate and never becomes a local actor identity.
            byte[] certificateChain;
            try (var chain = Files.newInputStream(config.certificateChain())) {
                certificateChain = chain.readNBytes(256 * 1024 + 1);
            }
            if (certificateChain.length == 0 || certificateChain.length > 256 * 1024) {
                throw new IllegalArgumentException("Invalid bounded local Meta certificate chain");
            }
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(
                    new ByteArrayInputStream(certificateChain));
            actualLocalLeafSha256 = ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(leaf.getEncoded()));
            io.grpc.ChannelCredentials credentials;
            try (var key = Files.newInputStream(config.privateKey())) {
                credentials = TlsChannelCredentials.newBuilder()
                        .trustManager(MetaPeerTrust.create(config))
                        .keyManager(new ByteArrayInputStream(certificateChain), key).build();
            }
            channel = Grpc.newChannelBuilderForAddress(config.hostname(), config.port(), credentials)
                    .disableRetry().maxInboundMessageSize(RegistryClient.MAX_CHANNEL_MESSAGE_BYTES).build();
        } catch (Exception failure) {
            throw new IllegalArgumentException("Failed to initialize authenticated Meta endpoint", failure);
        }
        anchorClient = new CurrentAnchorClient(channel);
        registryClient = new RegistryClient(channel);
    }

    /** One bounded dispatch. The supplied descriptor enforces the method's response limit. */
    static <Q extends Message, S extends Message> S unary(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow) {
        if (request.getSerializedSize() > maxRequestBytes) {
            throw new IllegalArgumentException("Meta request exceeds method bound");
        }
        var response = ClientCalls.blockingUnaryCall(channel, method,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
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

    /** Reports one bounded advisory soft sample by the exact current Ready Worker fence. */
    public ReportWorkerSoftTelemetryResponse reportWorkerSoftTelemetry(MetaRoute route,
                                                                       ReportWorkerSoftTelemetryRequest request) {
        requireRoute(route);
        return registryClient.reportSoftTelemetry(route, request);
    }

    /** Coordinator-authorized read of one bounded current soft sample; absence stays explicit. */
    public ReadWorkerSoftTelemetryResponse readWorkerSoftTelemetry(MetaRoute route,
                                                                   ReadWorkerSoftTelemetryRequest request) {
        requireRoute(route);
        return registryClient.readSoftTelemetry(route, request);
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

    /** Internal Coordinator-only proof request, bound to the original presented Worker TLS leaf. */
    public WorkerTelemetryVerification verifyWorkerTelemetryPeer(MetaRoute route,
            org.pangrova.protocol.meta.v1.VerifyWorkerTelemetryPeerRequest request) {
        requireRoute(route);
        return registryClient.verifyTelemetryPeer(route, request);
    }

    /** Identity only for an existing private task purpose, never a task or provider grant. */
    public WorkerPrivatePeerVerification verifyWorkerPrivatePeer(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorProcessFence expectedCoordinator,
            org.pangrova.protocol.meta.v1.VerifyWorkerPrivatePeerRequest request) {
        requireRoute(route);
        return registryClient.verifyPrivatePeer(route, expectedCoordinator, request);
    }

    public WorkerMembershipSession workerMembership(MetaRoute route,
            org.pangrova.protocol.meta.v1.WorkerRegistration registration, java.time.Duration lease) {
        requireRoute(route);
        return new WorkerMembershipSession(this, route, registration, lease);
    }

    /** Resolve an exact current active scope through the selected root, without following any arbitrary endpoint. */
    public MetaRoute resolveScopeRoute(MetaRoute root, ByteString scope, Instant deadline) {
        requireRoute(root);
        return new RootDirectoryReadClient(channel).resolve(root, scope, deadline);
    }

    /** The local Coordinator uses this same authenticated selected channel, never a second channel. */
    public CoordinatorMembershipSession coordinatorMembership(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorRegistration registration, java.time.Duration lease) {
        requireRoute(route);
        var membership = new CoordinatorMembershipClient(channel, route, registration.getIdentity(),
                actualLocalLeafSha256);
        return new CoordinatorMembershipSession(membership, registration, lease);
    }

    public CoordinatorMembershipClient coordinatorMembershipClient(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity identity) {
        requireRoute(route);
        return new CoordinatorMembershipClient(channel, route, identity, actualLocalLeafSha256);
    }

    /** The dedicated provider reverse port uses the sole authenticated selected channel. */
    public MetaBackupAuthorityClient backupAuthority(MetaRoute route, String logicalId, String processIncarnation) {
        requireRoute(route);
        return new MetaBackupAuthorityClient(channel, route, logicalId, processIncarnation);
    }

    /** Original execution ownership through the sole current authenticated channel. */
    public synchronized ExecutionOwnerClient executionOwner(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorProcessFence owner, int maxAnchors) {
        requireRoute(route);
        if (executionOwner == null) executionOwner = new ExecutionOwnerClient(channel, route, owner, maxAnchors);
        else if (!executionOwner.matches(route, owner, maxAnchors)) {
            throw new IllegalStateException("The selected client already owns a different execution authority view");
        }
        return executionOwner;
    }

    /** Original bounded query journal actions on this same authenticated channel. */
    public QueryJournalAuthorityClient queryJournalAuthority(MetaRoute executionRoute) {
        requireRoute(executionRoute);
        return new QueryJournalAuthorityClient(channel, executionRoute);
    }

    /** Managed Iceberg namespace/table pointer authority on this authenticated channel. */
    public ManagedIcebergCatalogAuthorityClient managedIcebergCatalogAuthority(MetaRoute route) {
        requireRoute(route);
        return new ManagedIcebergCatalogAuthorityClient(channel, route,
                java.util.HexFormat.of().formatHex(actualLocalLeafSha256.toByteArray()));
    }

    /** Sole original source catalog authority through this authenticated channel. */
    public SourceCatalogAuthorityClient sourceCatalogAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceCatalogAuthorityClient(channel, route);
    }

    /** Exact original Worker role2 selected task authority on this authenticated channel. */
    public WorkerExecutionAuthorityClient workerExecutionAuthority(MetaRoute root, MetaRoute registry) {
        requireRoute(root);
        requireRoute(registry);
        return new WorkerExecutionAuthorityClient(channel, root, registry);
    }

    /** Original managed source publication and stage authority on this same authenticated channel. */
    public SourcePublicationAuthorityClient sourcePublicationAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourcePublicationAuthorityClient(channel, route);
    }

    /** Authoritative FILE/Stage namespace and immutable storage-profile registry on the source channel. */
    public FileRegistryAuthorityClient fileRegistryAuthority(MetaRoute route) {
        requireRoute(route);
        return new FileRegistryAuthorityClient(channel, route);
    }

    /** Sole current AuthenticationIssuer source authority through this authenticated channel. */
    public SourceIssuerAuthorityClient sourceIssuerAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceIssuerAuthorityClient(channel, route);
    }

    /** Operator root provisioning through the sole authenticated selected channel. */
    public RootRecoveryAuthorityClient rootRecoveryAuthority(MetaRoute route, long administratorEnrollmentRevision) {
        requireRoute(route);
        return new RootRecoveryAuthorityClient(channel, route, actualLocalLeafSha256,
                administratorEnrollmentRevision);
    }

    /** Root-admin source bootstrap and catalog-config qualification on the same selected channel. */
    public SourceBootstrapAuthorityClient sourceBootstrapAuthority(MetaRoute rootRoute,
            long administratorEnrollmentRevision) {
        requireRoute(rootRoute);
        return new SourceBootstrapAuthorityClient(channel, rootRoute, actualLocalLeafSha256,
                administratorEnrollmentRevision);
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
