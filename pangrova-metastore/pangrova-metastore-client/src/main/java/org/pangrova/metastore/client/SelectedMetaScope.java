package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * A directory scope on one pinned client. Each authority checks its own role and scope.
 * Selecting another certificate preserves the exact directory cut and rechecks the peer group.
 */
@Internal
public final class SelectedMetaScope {
    private final MetaClient client;
    private final MetaRoute route;

    private SelectedMetaScope(MetaClient client, MetaRoute route) {
        client.requireRoute(route);
        this.client = client;
        this.route = route;
    }

    public static SelectedMetaScope bind(MetaClient client, ReadRoute selected) {
        return new SelectedMetaScope(client, MetaWireCodec.decodeRoute(selected));
    }

    public SelectedMetaScope resolve(ByteString scope, Instant deadline) {
        return new SelectedMetaScope(client, client.resolveScopeRoute(route, scope, deadline));
    }

    public SelectedMetaScope on(MetaClient role) {
        client.requireRoute(route);
        return role == client ? this : new SelectedMetaScope(role, route);
    }

    public ReadRoute wire() {
        client.requireRoute(route);
        return MetaWireCodec.encodeRoute(route);
    }

    public long authorityEpoch() {
        return route.authorityEpoch();
    }

    public CoordinatorMembershipSession coordinatorMembership(CoordinatorRegistration registration, Duration lease) {
        return client.coordinatorMembership(route, registration, lease);
    }

    public CoordinatorMembershipClient coordinatorMembershipClient(CoordinatorProcessIdentity identity) {
        return client.coordinatorMembershipClient(route, identity);
    }

    public RegistryDiscovery registryDiscovery(int pageMembers, int pageBytes, int maxRoster,
            long maxStaticBytes, Duration maxViewLifetime) {
        return client.registryDiscovery(route, pageMembers, pageBytes, maxRoster, maxStaticBytes, maxViewLifetime);
    }

    public Optional<ExecutionAnchor> readCurrentExecutionAnchor(String executionId, Instant deadline,
            OptionalLong minimumRevision) {
        return client.readCurrentExecutionAnchor(route, executionId, deadline, minimumRevision);
    }

    public ShuffleProofClient shuffleProof(SelectedMetaScope execution, ExecutionAnchor grant,
            long enrollment, Instant deadline, MetaCallDeadline workflow) {
        if (client != execution.client) {
            throw new IllegalArgumentException("Shuffle and execution must use the same Coordinator channel");
        }
        return new ShuffleProofClient(client.channel(), wire(), execution.wire(), grant, enrollment, deadline, workflow);
    }

    public ExecutionOwnerClient executionOwner(CoordinatorProcessFence owner, int maxAnchors) {
        return client.executionOwner(route, owner, maxAnchors);
    }

    public QueryJournalAuthorityClient queryJournalAuthority() {
        return client.queryJournalAuthority(route);
    }

    public ManagedIcebergCatalogAuthorityClient managedIcebergCatalogAuthority() {
        return client.managedIcebergCatalogAuthority(route);
    }

    public MaterializationAuthorityClient materializationAuthority() {
        return client.materializationAuthority(route);
    }

    /** Read one registered, complete bounded metadata projection on this selected scope. */
    public <R, E extends Exception> R readList(
            MetadataListRequest<R, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return client.readList(route, request, deadline, workflow);
    }

    /** Read one registered cursor page, retaining its original observation expiry and continuation. */
    public <P, E extends Exception> P readPage(
            MetadataPageRequest<P, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return client.readPage(route, request, deadline, workflow);
    }

    /** Read one exact registered business record on the original selected scope. */
    public <P, E extends Exception> P get(
            MetadataGetRequest<P, E> request, Instant deadline, MetaCallDeadline workflow) throws E {
        return client.get(route, request, deadline, workflow);
    }

    /** Submit one registered business command on the original selected scope. */
    public <M, R, E extends Exception> M write(
            MetadataWriteRequest<M, R, E> request, MetaCallDeadline workflow) throws E {
        return client.write(route, request, workflow);
    }

    /** Confirm the original registered command without submitting it again. */
    public <M, R, E extends Exception> R resolveWrite(
            MetadataWriteRequest<M, R, E> request, Instant statusDeadline, MetaCallDeadline workflow) throws E {
        return client.resolveWrite(route, request, statusDeadline, workflow);
    }

    public SemanticViewAuthorityClient semanticViewAuthority() {
        return client.semanticViewAuthority(route);
    }

    /** Persistent HTTP delivery on the selected Coordinator source channel. */
    public LineageDeliveryClient lineageDelivery() {
        return client.lineageDelivery(route);
    }

    public OrdinaryIcebergSeedClient icebergSeeds() {
        return client.icebergSeeds(route);
    }

    public ManagedNativeSlotClient nativeSlots(){ return client.nativeSlots(route); }

    public OrdinaryIcebergAppendClient icebergAppends() {
        return client.icebergAppends(route);
    }

    /** Exact original frozen private refresh and committed REDO; never ordinary write authority. */
    public PrivateMaterializationNativeClient privateMaterializationNative() {
        return client.privateMaterializationNative(route);
    }

    public MaterializationDefinitionClient materializationDefinitions() {
        return client.materializationDefinitions(route);
    }

    public StreamDefinitionClient streamDefinitions() {
        return client.streamDefinitions(route);
    }

    public SecurityAuditClient securityAudit() {
        return client.securityAudit(route);
    }

    public IndexBuildClient indexBuilds() {
        return client.indexBuilds(route);
    }

    public GenerationClient generationJobs() {
        return client.generationJobs(route);
    }

    public CompactionPageClient compactionPage() {
        return client.compactionPage(route);
    }

    public TableMaintenanceClient tableMaintenance() {
        return client.tableMaintenance(route);
    }

    public PaimonCatalogClient paimonCatalog() {
        return client.paimonCatalog(route);
    }

    public TenantMembershipClient tenantMembership() {
        return client.tenantMembership(route);
    }

    public EmbeddingAuthorityClient embeddingAuthority() {
        return client.embeddingAuthority(route);
    }

    public AiModelAuthorityClient aiModelAuthority() {
        return client.aiModelAuthority(route);
    }

    public CdcAuthorityClient cdcAuthority() {
        return client.cdcAuthority(route);
    }

    public GeneratedPublicationClient generatedPublication() {
        return client.generatedPublication(route);
    }

    public IndexAuthorityClient indexAuthority() {
        return client.indexAuthority(route);
    }

    public PrivilegeAuthorityClient privilegeAuthority() {
        return client.privilegeAuthority(route);
    }

    public QualityRuleAuthorityClient qualityRuleAuthority() {
        return client.qualityRuleAuthority(route);
    }

    public QualityResultAuthorityClient qualityResultAuthority() {
        return client.qualityResultAuthority(route);
    }

    public SemanticDefinitionAuthorityClient semanticDefinitionAuthority() {
        return client.semanticDefinitionAuthority(route);
    }

    public SourceCatalogAuthorityClient sourceCatalogAuthority() {
        return client.sourceCatalogAuthority(route);
    }

    public SourcePublicationAuthorityClient sourcePublicationAuthority() {
        return client.sourcePublicationAuthority(route);
    }

    public FileRegistryAuthorityClient fileRegistryAuthority() {
        return client.fileRegistryAuthority(route);
    }

    public SourceIssuerAuthorityClient sourceIssuerAuthority() {
        return client.sourceIssuerAuthority(route);
    }
}
