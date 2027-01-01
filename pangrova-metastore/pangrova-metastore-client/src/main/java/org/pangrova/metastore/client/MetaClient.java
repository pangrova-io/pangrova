package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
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

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Long-lived authenticated private Meta channel; no cache, arbitrary redirect or alternate backend. */
@Internal
public final class MetaClient implements AutoCloseable {
    private final MetaClientChannel selected;
    private final CurrentAnchorClient anchorClient;
    private final RegistryClient registryClient;
    private ExecutionOwnerClient executionOwner;

    /** Creates one channel for the verified directory-selected endpoint. */
    public MetaClient(MetaClientConfig config) {
        selected = new MetaClientChannel(Objects.requireNonNull(config));
        anchorClient = new CurrentAnchorClient(selected.channel());
        registryClient = new RegistryClient(selected);
    }

    /** Require the leaf selected for this channel to match the enrolled process. */
    public void requireLocalLeafSha256(String expectedHex) {
        if (!java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()).equals(expectedHex)) {
            throw new IllegalStateException("Meta channel identity differs from the enrolled process");
        }
    }

    /** Raw shared channel for internal collaborators and same-channel transport tests. */
    Channel channel() { return selected.channel(); }

    /** One bounded dispatch. The supplied descriptor enforces the method's response limit. */
    static <Q extends Message, S extends Message> S unary(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow) {
        return MetaUnaryInvoker.invoke(channel, method, request, maxRequestBytes, workflow);
    }

    /** Returns only an authoritative live anchor or authoritative no-live observation; failures throw. */
    Optional<ExecutionAnchor> readCurrentExecutionAnchor(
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
        return mutateWorker(route, request, () -> {});
    }

    WorkerMutationResponse mutateWorker(MetaRoute route, WorkerMutationRequest request, Runnable onDispatch) {
        requireRoute(route);
        return registryClient.mutate(route, request, onDispatch);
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

    RegistryDiscovery registryDiscovery(MetaRoute route, int pageMembers, int pageBytes, int maxRoster,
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
    MetaRoute resolveScopeRoute(MetaRoute root, ByteString scope, Instant deadline) {
        requireRoute(root);
        return new RootDirectoryReadClient(selected.channel()).resolve(root, scope, deadline);
    }

    /** The local Coordinator uses this same authenticated selected channel, never a second channel. */
    CoordinatorMembershipSession coordinatorMembership(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorRegistration registration, java.time.Duration lease) {
        requireRoute(route);
        var membership = new CoordinatorMembershipClient(selected.channel(), route, registration.getIdentity(),
                selected.localLeafSha256());
        return new CoordinatorMembershipSession(membership, registration, lease);
    }

    CoordinatorMembershipClient coordinatorMembershipClient(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity identity) {
        requireRoute(route);
        return new CoordinatorMembershipClient(selected.channel(), route, identity, selected.localLeafSha256());
    }

    /** The dedicated provider reverse port uses the sole authenticated selected channel. */
    public MetaBackupAuthorityClient backupAuthority(MetaRoute route, String logicalId, String processIncarnation) {
        requireRoute(route);
        return new MetaBackupAuthorityClient(selected.channel(), route, logicalId, processIncarnation);
    }

    /** Original execution ownership through the sole current authenticated channel. */
    synchronized ExecutionOwnerClient executionOwner(MetaRoute route,
            org.pangrova.protocol.meta.v1.CoordinatorProcessFence owner, int maxAnchors) {
        requireRoute(route);
        if (executionOwner == null) {
            executionOwner = new ExecutionOwnerClient(selected.channel(), route, owner, maxAnchors);
        } else if (!executionOwner.matches(route, owner, maxAnchors)) {
            throw new IllegalStateException("The selected client already owns a different execution authority view");
        }
        return executionOwner;
    }

    /** Original bounded query journal actions on this same authenticated channel. */
    QueryJournalAuthorityClient queryJournalAuthority(MetaRoute executionRoute) {
        requireRoute(executionRoute);
        return new QueryJournalAuthorityClient(selected.channel(), executionRoute);
    }

    /** Managed Iceberg namespace/table pointer authority on this authenticated channel. */
    ManagedIcebergCatalogAuthorityClient managedIcebergCatalogAuthority(MetaRoute route) {
        requireRoute(route);
        return new ManagedIcebergCatalogAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Current tenant publication directory on the selected source channel. */
    MaterializationAuthorityClient materializationAuthority(MetaRoute route) {
        requireRoute(route);
        return new MaterializationAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    <R, E extends Exception> R readList(
            MetaRoute route, MetadataListRequest<R, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return Objects.requireNonNull(request).execute(this, route, deadline, workflow);
    }

    <P, E extends Exception> P readPage(
            MetaRoute route, MetadataPageRequest<P, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return Objects.requireNonNull(request).execute(this, route, deadline, workflow);
    }

    <P, E extends Exception> P get(
            MetaRoute route, MetadataGetRequest<P, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return Objects.requireNonNull(request).execute(this, route, deadline, workflow);
    }

    <M, R, E extends Exception> M write(
            MetaRoute route, MetadataWriteRequest<M, R, E> request, MetaCallDeadline workflow) throws E {
        return Objects.requireNonNull(request).execute(this, route, workflow);
    }

    <M, R, E extends Exception> R resolveWrite(
            MetaRoute route, MetadataWriteRequest<M, R, E> request, Instant statusDeadline,
            MetaCallDeadline workflow) throws E {
        return Objects.requireNonNull(request).resolve(this, route, statusDeadline, workflow);
    }

    /** Bounded Semantic View observations on the selected source channel. */
    SemanticViewAuthorityClient semanticViewAuthority(MetaRoute route) {
        requireRoute(route);
        return new SemanticViewAuthorityClient(selected.channel(), route);
    }

    LineageDeliveryClient lineageDelivery(MetaRoute route) {
        requireRoute(route);
        return new LineageDeliveryClient(selected.channel(), route, selected.localLeafSha256());
    }

    OrdinaryIcebergSeedClient icebergSeeds(MetaRoute route) {
        requireRoute(route);
        return new OrdinaryIcebergSeedClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    ManagedNativeSlotClient nativeSlots(MetaRoute route){
        requireRoute(route);
        return new ManagedNativeSlotClient(selected.channel(),route, java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    OrdinaryIcebergAppendClient icebergAppends(MetaRoute route) {
        requireRoute(route);
        return new OrdinaryIcebergAppendClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    PrivateMaterializationNativeClient privateMaterializationNative(MetaRoute route) {
        requireRoute(route);
        return new PrivateMaterializationNativeClient(selected.channel(),route);
    }

    MaterializationDefinitionClient materializationDefinitions(MetaRoute route) {
        requireRoute(route);
        return new MaterializationDefinitionClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    StreamDefinitionClient streamDefinitions(MetaRoute route) {
        requireRoute(route);
        return new StreamDefinitionClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    SecurityAuditClient securityAudit(MetaRoute route) {
        requireRoute(route);
        return new SecurityAuditClient(selected.channel(), route, selected.localLeafSha256());
    }

    IndexBuildClient indexBuilds(MetaRoute route) {
        requireRoute(route);
        return new IndexBuildClient(selected.channel(), route, selected.localLeafSha256());
    }

    GenerationClient generationJobs(MetaRoute route) {
        requireRoute(route);
        return new GenerationClient(selected.channel(), route, selected.localLeafSha256());
    }

    CompactionPageClient compactionPage(MetaRoute route) {
        requireRoute(route);
        return new CompactionPageClient(selected.channel(), route, selected.localLeafSha256());
    }

    TableMaintenanceClient tableMaintenance(MetaRoute route) {
        requireRoute(route);
        return new TableMaintenanceClient(selected.channel(), route, selected.localLeafSha256());
    }

    PaimonCatalogClient paimonCatalog(MetaRoute route) {
        requireRoute(route);
        return new PaimonCatalogClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    TenantMembershipClient tenantMembership(MetaRoute route) {
        requireRoute(route);
        return new TenantMembershipClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    EmbeddingAuthorityClient embeddingAuthority(MetaRoute route) {
        requireRoute(route);
        return new EmbeddingAuthorityClient(selected.channel(), route, selected.localLeafSha256());
    }

    AiModelAuthorityClient aiModelAuthority(MetaRoute route) {
        requireRoute(route);
        return new AiModelAuthorityClient(selected.channel(), route, selected.localLeafSha256());
    }

    CdcAuthorityClient cdcAuthority(MetaRoute route) {
        requireRoute(route);
        return new CdcAuthorityClient(selected.channel(), route, selected.localLeafSha256());
    }

    PrivilegeAuthorityClient privilegeAuthority(MetaRoute route) {
        requireRoute(route);
        return new PrivilegeAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Original generated-value manifest custody on this authenticated source channel. */
    GeneratedPublicationClient generatedPublication(MetaRoute route) {
        requireRoute(route);
        return new GeneratedPublicationClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Index authority bound to this Coordinator's source channel. */
    IndexAuthorityClient indexAuthority(MetaRoute route) {
        requireRoute(route);
        return new IndexAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Quality rule authority bound to this Coordinator's source channel. */
    QualityRuleAuthorityClient qualityRuleAuthority(MetaRoute route) {
        requireRoute(route);
        return new QualityRuleAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Quality result authority bound to this Coordinator's source channel. */
    QualityResultAuthorityClient qualityResultAuthority(MetaRoute route) {
        requireRoute(route);
        return new QualityResultAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Single-submission Semantic View mutations through this authenticated channel. */
    SemanticDefinitionAuthorityClient semanticDefinitionAuthority(MetaRoute route) {
        requireRoute(route);
        return new SemanticDefinitionAuthorityClient(selected.channel(), route,
                java.util.HexFormat.of().formatHex(selected.localLeafSha256().toByteArray()));
    }

    /** Sole original source catalog authority through this authenticated channel. */
    SourceCatalogAuthorityClient sourceCatalogAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceCatalogAuthorityClient(selected.channel(), route);
    }

    /** Exact original Worker role2 selected task authority on this authenticated channel. */
    public WorkerExecutionAuthorityClient workerExecutionAuthority(MetaRoute root, MetaRoute registry) {
        requireRoute(root);
        requireRoute(registry);
        return new WorkerExecutionAuthorityClient(selected.channel(), root, registry);
    }

    /** Original managed source publication and stage authority on this same authenticated channel. */
    SourcePublicationAuthorityClient sourcePublicationAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourcePublicationAuthorityClient(selected.channel(), route);
    }

    /** Authoritative FILE/Stage namespace and immutable storage-profile registry on the source channel. */
    FileRegistryAuthorityClient fileRegistryAuthority(MetaRoute route) {
        requireRoute(route);
        return new FileRegistryAuthorityClient(selected.channel(), route);
    }

    /** Sole current AuthenticationIssuer source authority through this authenticated channel. */
    SourceIssuerAuthorityClient sourceIssuerAuthority(MetaRoute route) {
        requireRoute(route);
        return new SourceIssuerAuthorityClient(selected.channel(), route);
    }

    /** Operator root provisioning through the sole authenticated selected channel. */
    public RootRecoveryAuthorityClient rootRecoveryAuthority(MetaRoute route, long administratorEnrollmentRevision) {
        requireRoute(route);
        return new RootRecoveryAuthorityClient(selected.channel(), route, selected.localLeafSha256(),
                administratorEnrollmentRevision);
    }

    /** Root-admin source bootstrap and catalog-config qualification on the same selected channel. */
    public SourceBootstrapAuthorityClient sourceBootstrapAuthority(MetaRoute rootRoute,
            long administratorEnrollmentRevision) {
        requireRoute(rootRoute);
        return new SourceBootstrapAuthorityClient(selected.channel(), rootRoute, selected.localLeafSha256(),
                administratorEnrollmentRevision);
    }

    /** Non-root target-group provision, resolution and status on the same selected root channel. */
    public RootGroupProvisionClient rootGroupProvision(MetaRoute rootRoute) {
        requireRoute(rootRoute);
        return new RootGroupProvisionClient(selected.channel(), rootRoute, selected.localLeafSha256());
    }

    void requireRoute(MetaRoute route) {
        selected.requireRoute(route);
    }

    @Override
    public void close() {
        selected.close();
    }
}
