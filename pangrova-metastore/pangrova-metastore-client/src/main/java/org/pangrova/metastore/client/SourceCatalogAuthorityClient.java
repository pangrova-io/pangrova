package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogAction;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferObservation;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferReadPurpose;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferRequest;
import org.pangrova.protocol.meta.v1.ReadCatalogConfigTransferResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.SourceMetadataPrivilege;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceFileAclCheck;
import org.pangrova.protocol.meta.v1.SourceFileAclObject;
import org.pangrova.protocol.meta.v1.SourceTenantMembershipObservation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Original catalog transactions on the sole current authenticated Meta channel. No automatic retries. */
@Internal
public final class SourceCatalogAuthorityClient {
    private static final int MAX_FRAME = 512 * 1024;
    private static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> MUTATE =
            SourceAuthorityChecks.mutationMethod(MAX_FRAME);
    private static final MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse> RESOLVE =
            SourceAuthorityChecks.resolutionMethod(MAX_FRAME);
    private static final int MAX_READ_FRAME = 16 * 1024;
    private static final int MAX_CATALOG_ACL_FRAME = 4 * 1024 * 1024;
    private static final int MAX_CATALOG_ACL_REQUEST = 16 * 1024;
    private static final long MAX_CONFIG_BYTES = 4 * 1024 * 1024;
    private static final MethodDescriptor<ReadCatalogConfigTransferRequest, ReadCatalogConfigTransferResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadCatalogConfigTransferMethod(),
                    ReadCatalogConfigTransferResponse.parser(), MAX_READ_FRAME);
    private static final MethodDescriptor<ReadSourceCatalogAclRequest, ReadSourceCatalogAclResponse>
            READ_CATALOG_ACL = MetaWireCodec.boundedResponse(
                    SourceAuthorityServiceGrpc.getReadSourceCatalogAclMethod(),
                    ReadSourceCatalogAclResponse.parser(), MAX_CATALOG_ACL_FRAME);
    // This projection carries only one principal, tenant, signed query limits and selected cut.
    private static final MethodDescriptor<ReadSourceCatalogAclRequest, ReadSourceCatalogAclResponse>
            READ_TENANT_MEMBERSHIP = MetaWireCodec.boundedResponse(
                    SourceAuthorityServiceGrpc.getReadSourceCatalogAclMethod(),
                    ReadSourceCatalogAclResponse.parser(), MAX_READ_FRAME);
    private final Channel channel;
    private final ReadRoute route;

    SourceCatalogAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) throw new IllegalArgumentException("Wrong source scope");
    }

    /** Select this actual channel's current dedicated actor; no caller-supplied certificate. */
    public SourceAuthorityActorClient.VerifiedCurrentActor currentProviderActor(Instant deadline,
            MetaCallDeadline workflow) {
        return SourceAuthorityActorClient.read(channel, route,
                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER,
                deadline, workflow);
    }

    /** Bind the selected live proof to this exact provider channel and original workflow. */
    public SourceCatalogIntentCodec.ProviderActor requireProviderActor(
            SourceAuthorityActorClient.VerifiedCurrentActor selected, MetaCallDeadline workflow) {
        selected.require(channel, route,
                RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER,
                workflow);
        return new SourceCatalogIntentCodec.ProviderActor(selected.certificate(), selected.enrollmentRevision());
    }

    public sealed interface MutationResult permits Committed, Entered, Unavailable {}

    public sealed interface ResolutionResult permits Committed, Missing, Unavailable {}

    public sealed interface CatalogAclResult permits VerifiedCatalogAcl, Unavailable {}

    public sealed interface TenantMembershipResult permits VerifiedTenantMembership, Unavailable {}

    /** Both membership and its absence are observations under the original bounded workflow. */
    public abstract static sealed class VerifiedTenantMembership implements TenantMembershipResult
            permits ActiveTenantMembership, NoActiveTenantMembership {
        private final String principal;
        private final long authorizationRevision;
        private final MetaCallDeadline workflow;

        private VerifiedTenantMembership(SourceTenantMembershipObservation observation, MetaCallDeadline workflow) {
            this.principal = observation.getPrincipal();
            this.authorizationRevision = observation.getAuthorizationRevision();
            this.workflow = workflow;
        }

        public final String principal() { return principal; }
        public final long authorizationRevision() { return authorizationRevision; }
        public final void requireLive() { workflow.requireLive(); }
    }

    /** The selected tenant's signed ceilings do not establish current usage or remaining capacity. */
    public static final class ActiveTenantMembership extends VerifiedTenantMembership {
        private final String tenant;
        private final TenantQueryLimits queryLimits;
        private final OptionalLong activeExecutionCount;
        private final Instant expiresAt;

        private ActiveTenantMembership(SourceTenantMembershipObservation observation, MetaCallDeadline workflow,
                Instant expiresAt) {
            super(observation, workflow);
            this.expiresAt = expiresAt;
            this.tenant = observation.getTenant();
            this.activeExecutionCount = observation.hasActiveExecutionCount()
                    ? OptionalLong.of(observation.getActiveExecutionCount()) : OptionalLong.empty();
            try {
                SourceCatalogAclView.requireText(tenant, "tenant", 1024);
                this.queryLimits = new TenantQueryLimits(observation.getMaxConcurrentQueries(),
                        observation.getMaxQueuedQueries(), observation.getMaxDailyQueryCount(),
                        observation.getMaxDailyScanBytes());
            } catch (IllegalArgumentException malformed) {
                throw Status.DATA_LOSS.withDescription("Malformed active tenant or query limits")
                        .withCause(malformed).asRuntimeException();
            }
        }

        public String tenant() { return tenant; }
        public Instant expiresAt() { return expiresAt; }

        /** Charged slots at the applied revision. A lease timeout alone does not free a slot. */
        public OptionalLong activeExecutionCount() {
            requireLive();
            return activeExecutionCount;
        }

        public TenantQueryLimits queryLimits() {
            requireLive();
            return queryLimits;
        }
    }

    /** A complete authoritative read found no active tenant for this principal. */
    public static final class NoActiveTenantMembership extends VerifiedTenantMembership {
        private NoActiveTenantMembership(SourceTenantMembershipObservation observation, MetaCallDeadline workflow) {
            super(observation, workflow);
        }
    }

    /** Verified exact effective catalog/ACL observation for metadata queries. */
    public static final class VerifiedCatalogAcl implements CatalogAclResult {
        private final SourceCatalogAclView.Observation observation;
        private final MetaCallDeadline workflow;

        private VerifiedCatalogAcl(SourceCatalogAclView.Observation observation,
                MetaCallDeadline workflow) {
            this.observation = observation;
            this.workflow = workflow;
        }

        public SourceCatalogAclView.Observation observation() { return observation; }

        public void requireLive() { workflow.requireLive(); }
    }

    /** Durable original outcome, including replay. This result never grants a fresh provider START. */
    public record Committed(SourceAuthorityMutationReceipt receipt) implements MutationResult, ResolutionResult {
        public Committed {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** Only a genuinely new committed START may return this one-shot outcome. */
    public static final class Entered implements MutationResult {
        private final SourceAuthorityMutationReceipt receipt;
        private final MetaCallDeadline workflow;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private Entered(SourceAuthorityMutationReceipt receipt, MetaCallDeadline workflow) {
            this.receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
            this.workflow = workflow;
        }

        public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }

        /** Claim this exact genuinely new START once, immediately before original physical I/O. */
        public String claimStart(DraftIntent original, String subject, SourceCatalogIntentCodec.Start action,
                Instant originalDeadline, MetaCallDeadline originalWorkflow) {
            var encoded = SourceCatalogIntentCodec.encodeIntent(original, subject, action, originalDeadline);
            if (workflow != originalWorkflow || !receipt.getOperationId().equals(encoded.operationId())
                    || !receipt.getIntentSha256().equals(encoded.intentSha256())) {
                throw new IllegalArgumentException("Changed original catalog START");
            }
            workflow.requireLive();
            if (!claimed.compareAndSet(false, true)) throw new IllegalStateException("Original START already claimed");
            workflow.requireLive();
            return SourceCatalogIntentCodec.startSha256(original, action.actor());
        }
    }

    /** Explicit hot/cold absence observation, not permission to retry an uncertain provider action. */
    public record Missing(SourceAuthorityMissing observation) implements ResolutionResult {
        public Missing {
            observation = MetaWireCodec.snapshot(observation, SourceAuthorityMissing.parser());
        }

        @Override public SourceAuthorityMissing observation() { return observation.toBuilder().build(); }
    }

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements MutationResult, ResolutionResult, TransferRead, CatalogAclResult, TenantMembershipResult {}

    /** Detach the exact incarnation without starting a configuration transfer. */
    public MutationResult drop(SourceCatalogIntentCodec.DropIntent original, String subject,
            Instant originalDeadline, MetaCallDeadline workflow) {
        workflow.limit(originalDeadline);
        var request = dropRequest(original, subject, originalDeadline);
        var response = MetaClient.unary(channel, MUTATE, request, MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> requireDrop(request, original, response.getReceipt());
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid("Invalid catalog removal result");
        };
    }

    public ResolutionResult resolveDrop(SourceCatalogIntentCodec.DropIntent original, String subject,
            Instant originalDeadline, Instant statusDeadline, MetaCallDeadline workflow) {
        workflow.limit(statusDeadline);
        var request = dropRequest(original, subject, originalDeadline);
        var response = MetaClient.unary(channel, RESOLVE, ResolveSourceAuthorityRequest.newBuilder()
                .setOriginal(request).setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(),
                MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> requireDrop(request, original, response.getReceipt());
            case MISSING -> new Missing(SourceAuthorityChecks.requireMissing(request, statusDeadline, response.getMissing()));
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid("Invalid catalog removal resolution");
        };
    }

    private SourceAuthorityMutationRequest dropRequest(SourceCatalogIntentCodec.DropIntent original,
            String subject, Instant deadline) {
        var encoded = SourceCatalogIntentCodec.encodeDrop(original, subject, deadline);
        return SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(), deadline)
                .setCatalog(encoded.envelope()).build();
    }

    private static Committed requireDrop(SourceAuthorityMutationRequest request,
            SourceCatalogIntentCodec.DropIntent original, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var changed = receipt.getCatalogChanged();
        if (!receipt.hasCatalogChanged() || !changed.hasRevision()
                || changed.getRevision() != original.revision() || changed.hasDescriptorSha256()) {
            throw invalid("Wrong catalog removal outcome");
        }
        return new Committed(receipt);
    }

    /** Perform the exact original action without automatically retrying an uncertain result. */
    public MutationResult mutate(DraftIntent original, String subject, CatalogAction action,
            Instant originalDeadline, MetaCallDeadline workflow) {
        workflow.limit(originalDeadline);
        var request = request(original, subject, action, originalDeadline);
        var response = MetaClient.unary(channel, MUTATE, request, MAX_FRAME, workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> new Committed(requireReceipt(request, original, action, response.getReceipt()));
            case ENTERED -> {
                var entered = response.getEntered();
                if (action.tag() != 2 || entered.getKind() != SourceAuthorityEntered.Kind.CATALOG_CONFIG
                        || !entered.hasReceipt()) throw invalid("Unexpected source provider entry");
                yield new Entered(requireReceipt(request, original, action, entered.getReceipt()), workflow);
            }
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid("Absent source mutation result");
        };
    }

    /** Resolve original intent under a separate live status cap, without changing its stable original deadline. */
    public ResolutionResult resolve(DraftIntent original, String subject, CatalogAction action,
            Instant originalDeadline,
            Instant statusDeadline, MetaCallDeadline statusWorkflow) {
        statusWorkflow.limit(statusDeadline);
        var request = request(original, subject, action, originalDeadline);
        var response = MetaClient.unary(channel, RESOLVE, ResolveSourceAuthorityRequest.newBuilder()
                .setOriginal(request).setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(),
                MAX_FRAME, statusWorkflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> new Committed(requireReceipt(request, original, action, response.getReceipt()));
            case MISSING -> new Missing(
                    SourceAuthorityChecks.requireMissing(request, statusDeadline, response.getMissing()));
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid("Absent source resolution result");
        };
    }

    public sealed interface TransferRead permits VerifiedTransfer, Unavailable {}

    /** Exact selected current original slot. Custody-only proof never gives permission for new SDK I/O. */
    public static final class VerifiedTransfer implements TransferRead {
        private final CatalogConfigTransferObservation observation;
        private final TransferTarget target;
        private final Optional<TransferObject> acknowledged;
        private final Optional<SourceCatalogIntentCodec.ProviderActor> originalStarter;
        private final MetaCallDeadline workflow;

        private VerifiedTransfer(CatalogConfigTransferObservation observation, TransferTarget target,
                Optional<TransferObject> acknowledged, Optional<SourceCatalogIntentCodec.ProviderActor> originalStarter,
                MetaCallDeadline workflow) {
            this.observation = MetaWireCodec.snapshot(observation, CatalogConfigTransferObservation.parser());
            this.target = target;
            this.acknowledged = acknowledged;
            this.originalStarter = originalStarter;
            this.workflow = workflow;
        }

        public CatalogConfigTransferObservation observation() { return observation.toBuilder().build(); }
        public TransferTarget target() { return target; }
        public Optional<TransferObject> acknowledged() { return acknowledged; }
        public Optional<SourceCatalogIntentCodec.ProviderActor> originalStarter() { return originalStarter; }

        /** New physical verification requires an explicit live original foreground read. */
        public void requireLiveVerification(MetaCallDeadline expected) {
            if (workflow != expected || observation.getPurpose()
                    != CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_LIVE_ORIGINAL_DDL
                    || observation.getPhase() != 3) {
                throw new IllegalStateException("Catalog read does not authorize original verification");
            }
            workflow.requireLive();
        }
    }

    /** Read only the original pending transfer under an explicit live or exact START custody purpose. */
    public TransferRead readTransfer(DraftIntent original, String subject, CatalogAction action,
            Instant originalDeadline, Instant statusDeadline, CatalogConfigTransferReadPurpose purpose,
            String expectedPolicySha256, String expectedAcceptanceSha256, MetaCallDeadline workflow) {
        workflow.limit(statusDeadline);
        boolean custody = purpose
                == CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_ORIGINAL_STARTED_CUSTODY;
        if ((action.tag() != 1 && action.tag() != 2) || custody && action.tag() != 2
                || !custody && purpose
                    != CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_LIVE_ORIGINAL_DDL) {
            throw new IllegalArgumentException("Unsupported original catalog read purpose");
        }
        var request = request(original, subject, action, originalDeadline);
        var response = MetaClient.unary(channel, READ, ReadCatalogConfigTransferRequest.newBuilder()
                .setOriginal(request).setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline))
                .setPurpose(purpose).build(),
                MAX_FRAME, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing original catalog transfer observation");
        return requireTransfer(original, action, response.getObservation(), statusDeadline, purpose,
                expectedPolicySha256, expectedAcceptanceSha256, workflow);
    }

    /** Resolve just the current membership, independently of catalog roles and target privileges. */
    public TenantMembershipResult readTenantMembership(String principal, OptionalLong expectedRevision,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        return membership(principal, expectedRevision, absoluteDeadline, workflow, null);
    }

    /** Observe authoritative slot occupancy without issuing or extending an execution grant. */
    public TenantMembershipResult readTenantExecutionCount(String principal, String tenant, OptionalLong revision,
            Instant deadline, MetaCallDeadline workflow) {
        SourceCatalogAclView.requireText(tenant, "tenant", 1024);
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(tenant)) {
            throw new IllegalArgumentException("Invalid tenant encoding");
        }
        return membership(principal, revision, deadline, workflow, tenant);
    }

    private TenantMembershipResult membership(String principal, OptionalLong expectedRevision,
            Instant absoluteDeadline, MetaCallDeadline workflow, String tenant) {
        var builder = aclRequest(principal, expectedRevision, absoluteDeadline, workflow)
                .setResolveTenantFromPrincipal(true).setMembershipOnly(true);
        if (tenant != null) builder.setExecutionCountTenant(tenant);
        var request = builder.build();
        var response = MetaClient.unary(channel, READ_TENANT_MEMBERSHIP, request, MAX_CATALOG_ACL_REQUEST, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasMembership()) throw invalid("Missing tenant membership observation");
        var value = response.getMembership();
        requireMembershipIdentity(value, request);
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete tenant membership observation");
        }
        Instant observed = ReadObservationChecks.requireReadCut(route, value.getRoute(),
                value.getApplied(), value.getObservedAt(), absoluteDeadline);
        Instant expires = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(),
                absoluteDeadline, "Invalid tenant membership observation lifetime");
        VerifiedTenantMembership membership = value.hasTenant()
                ? new ActiveTenantMembership(value, workflow, expires)
                : new NoActiveTenantMembership(value, workflow);
        workflow.limit(expires);
        return membership;
    }

    private static void requireMembershipIdentity(SourceTenantMembershipObservation value,
            ReadSourceCatalogAclRequest request) {
        if (!value.getPrincipal().equals(request.getPrincipal()) || value.getAuthorizationRevision() <= 0
                || request.hasExpectedAuthorizationRevision()
                && value.getAuthorizationRevision() != request.getExpectedAuthorizationRevision()
                || value.hasActiveExecutionCount() != (value.hasTenant() && request.hasExecutionCountTenant())
                || value.hasActiveExecutionCount() && (value.getActiveExecutionCount() < 0
                        || !value.getTenant().equals(request.getExecutionCountTenant()))
                || value.hasTenant() != value.hasMaxConcurrentQueries()
                || value.hasTenant() != value.hasMaxQueuedQueries()
                || value.hasTenant() != value.hasMaxDailyQueryCount()
                || value.hasTenant() != value.hasMaxDailyScanBytes()) {
            throw invalid("Inconsistent tenant membership observation");
        }
    }

    private ReadSourceCatalogAclRequest.Builder aclRequest(String principal, OptionalLong expectedRevision,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        SourceCatalogAclView.requireText(principal, "principal", 1024);
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(principal)) {
            throw new IllegalArgumentException("Invalid principal encoding");
        }
        Objects.requireNonNull(expectedRevision, "expectedAuthorizationRevision");
        Objects.requireNonNull(absoluteDeadline, "absoluteDeadline");
        Objects.requireNonNull(workflow, "workflow");
        var builder = ReadSourceCatalogAclRequest.newBuilder().setRoute(route).setPrincipal(principal)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline));
        if (expectedRevision.isPresent()) {
            long revision = expectedRevision.getAsLong();
            if (revision <= 0) throw new IllegalArgumentException("Invalid expected authorization revision");
            builder.setExpectedAuthorizationRevision(revision);
        }
        workflow.limit(absoluteDeadline);
        return builder;
    }

    /**
     * Read the exact current effective catalog/ACL view for one SQL session
     * tenant/principal. Only a request without a check returns the complete
     * serving catalog roster. A target check selects at most its catalog.
     * The selected mTLS actor is the only caller identity;
     * unavailable or denied authority is never an empty or permissive view.
     */
    public CatalogAclResult readCatalogAcl(String tenant, String principal,
            Optional<SourceCatalogAclView.Check> check, OptionalLong expectedAuthorizationRevision,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        SourceCatalogAclView.requireText(tenant, "tenant", 1024);
        Objects.requireNonNull(check, "check");
        var builder = aclRequest(principal, expectedAuthorizationRevision, absoluteDeadline, workflow)
                .setTenant(tenant);
        selectMetadataTarget(builder, check);
        return readAcl(builder.build(), absoluteDeadline, workflow,
                value -> SourceCatalogAclView.decode(value, tenant, principal, check.orElse(null)));
    }

    private static void selectMetadataTarget(ReadSourceCatalogAclRequest.Builder builder,
            Optional<SourceCatalogAclView.Check> check) {
        if (check.isPresent()) {
            var selected = check.orElseThrow();
            builder.setPrivilege(protoPrivilege(selected.privilege())).setCatalog(selected.catalog());
            if (selected.schema() != null) builder.setSchema(selected.schema());
            if (selected.table() != null) builder.setTable(selected.table());
        }
    }

    /** Resolve the unique membership and the optional exact SQL target on the same selected view. */
    public CatalogAclResult readPrincipalCatalogAcl(String principal, Optional<SourceCatalogAclView.Check> check,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        var request = aclRequest(principal, OptionalLong.empty(), absoluteDeadline, workflow)
                .setResolveTenantFromPrincipal(true);
        selectMetadataTarget(request, check);
        return readAcl(request.build(), absoluteDeadline, workflow,
                value -> SourceCatalogAclView.decode(value, null, principal, check.orElse(null)));
    }

    /**
     * Read the exact current effective ACL view for one tenant/principal and
     * an optional FILE/Stage/storage-profile target. A checked response
     * projects only the target catalog, if applicable. When {@code tenant} is
     * empty, the server resolves the unique current active membership for the
     * principal inside the same pinned selected snapshot. The selected mTLS
     * actor remains the only caller identity.
     */
    public CatalogAclResult readFileAcl(java.util.Optional<String> tenant, String principal,
            java.util.Optional<SourceCatalogAclView.FileCheck> check,
            OptionalLong expectedAuthorizationRevision, Instant absoluteDeadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(check, "check");
        if (tenant.isPresent()) {
            SourceCatalogAclView.requireText(tenant.orElseThrow(), "tenant", 1024);
        }
        var builder = aclRequest(principal, expectedAuthorizationRevision, absoluteDeadline, workflow);
        if (tenant.isPresent()) {
            builder.setTenant(tenant.orElseThrow());
        } else {
            builder.setResolveTenantFromPrincipal(true);
        }
        if (check.isPresent()) {
            var selected = check.orElseThrow();
            var file = SourceFileAclCheck.newBuilder().setPrivilege(selected.privilege())
                    .setObject(protoFileObject(selected.object()));
            if (selected.catalog() != null) file.setCatalog(selected.catalog());
            if (selected.schema() != null) file.setSchema(selected.schema());
            if (selected.name() != null) file.setName(selected.name());
            builder.setFileCheck(file);
        }
        return readAcl(builder.build(), absoluteDeadline, workflow,
                value -> SourceCatalogAclView.decodeFile(value, tenant.orElse(null), principal, check.orElse(null)));
    }

    private CatalogAclResult readAcl(ReadSourceCatalogAclRequest request, Instant absoluteDeadline,
            MetaCallDeadline workflow, Function<SourceCatalogAclObservation, SourceCatalogAclView.Observation> decode) {
        var response = MetaClient.unary(channel, READ_CATALOG_ACL, request, MAX_CATALOG_ACL_REQUEST, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing effective catalog ACL observation");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete effective catalog ACL observation");
        }
        if (request.hasExpectedAuthorizationRevision()
                && value.getAuthorizationRevision() != request.getExpectedAuthorizationRevision()) {
            throw invalid("Changed effective catalog ACL authorization revision");
        }
        Instant observed = ReadObservationChecks.requireReadCut(route, value.getRoute(),
                value.getApplied(), value.getObservedAt(), absoluteDeadline);
        Instant expires = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(),
                absoluteDeadline, "Invalid effective catalog ACL observation lifetime");
        try {
            var observation = decode.apply(value);
            workflow.limit(expires);
            return new VerifiedCatalogAcl(observation, workflow);
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed effective catalog ACL observation")
                    .withCause(malformed).asRuntimeException();
        }
    }

    private static SourceFileAclObject protoFileObject(SourceCatalogAclView.FileObject object) {
        return switch (object) {
            case VOLUME -> SourceFileAclObject.SOURCE_FILE_ACL_OBJECT_VOLUME;
            case STAGE -> SourceFileAclObject.SOURCE_FILE_ACL_OBJECT_STAGE;
            case STORAGE_PROFILE -> SourceFileAclObject.SOURCE_FILE_ACL_OBJECT_STORAGE_PROFILE;
        };
    }

    private static SourceMetadataPrivilege protoPrivilege(SourceCatalogAclView.Privilege privilege) {
        return switch (privilege) {
            case SELECT -> SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SELECT;
            case SHOW_SCHEMAS -> SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SHOW_SCHEMAS;
            case SHOW_TABLES -> SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SHOW_TABLES;
            case SHOW_COLUMNS -> SourceMetadataPrivilege.SOURCE_METADATA_PRIVILEGE_SHOW_COLUMNS;
        };
    }

    private VerifiedTransfer requireTransfer(DraftIntent original, CatalogAction action,
            CatalogConfigTransferObservation value, Instant statusDeadline, CatalogConfigTransferReadPurpose purpose,
            String expectedPolicy, String expectedAcceptance, MetaCallDeadline workflow) {
        ReadObservationChecks.requireCut(route, value.getRoute(), value.getApplied(), value.hasCellRevision(),
                value.getCellRevision(), value.getObservedAt(), statusDeadline);
        if (value.getPurpose() != purpose || !value.hasPhase() || value.getPhase() < 1 || value.getPhase() > 4
                || !SourceAuthorityChecks.digestMatches(expectedPolicy, value.getProviderPolicySha256())
                || !SourceAuthorityChecks.digestMatches(expectedAcceptance, value.getProviderAcceptanceSha256())) {
            throw invalid("Changed original catalog transfer authority");
        }
        requireDigest(value.getTransferSha256());
        int phase = value.getPhase();
        if (value.hasOriginalStartSha256() != (phase >= 2)
                || value.hasOriginalStartCertificateSha256() != (phase >= 2)
                || value.hasOriginalStartEnrollmentRevision() != (phase >= 2)
                || value.hasCanonicalAcknowledgedRef() != (phase >= 3)
                || value.hasVerifiedDescriptorSha256() != (phase == 4)) {
            throw invalid("Malformed original catalog transfer phase");
        }
        var starter = Optional.<SourceCatalogIntentCodec.ProviderActor>empty();
        if (phase >= 2) {
            requireDigest(value.getOriginalStartCertificateSha256());
            if (value.getOriginalStartEnrollmentRevision() <= 0) throw invalid("Invalid original START actor");
            var actor = new SourceCatalogIntentCodec.ProviderActor(
                    HexFormat.of().formatHex(value.getOriginalStartCertificateSha256().toByteArray()),
                    value.getOriginalStartEnrollmentRevision());
            if (!SourceAuthorityChecks.digestMatches(SourceCatalogIntentCodec.startSha256(original, actor),
                    value.getOriginalStartSha256())) {
                throw invalid("Changed original catalog START identity");
            }
            boolean custody = purpose
                    == CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_ORIGINAL_STARTED_CUSTODY;
            if (action instanceof SourceCatalogIntentCodec.Start requested
                    && (custody || phase == 2) && !actor.equals(requested.actor())) {
                throw invalid("Original catalog START belongs to another provider");
            }
            starter = Optional.of(actor);
        } else if (purpose
                == CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_ORIGINAL_STARTED_CUSTODY) {
            throw invalid("Unstarted source has no custody");
        }
        if (phase == 4) requireDigest(value.getVerifiedDescriptorSha256());
        try {
            TransferTarget target = TransferTarget.decode(value.getCanonicalImmutableTarget().toByteArray(),
                    MAX_CONFIG_BYTES);
            if (!target.equals(original.draft().target())) throw invalid("Changed original catalog target");
            var acknowledged = Optional.<TransferObject>empty();
            if (phase >= 3) {
                TransferObject ref = TransferObject.decode(value.getCanonicalAcknowledgedRef().toByteArray(),
                        MAX_CONFIG_BYTES);
                target.requireMatches(ref, MAX_CONFIG_BYTES);
                acknowledged = Optional.of(ref);
            }
            workflow.requireLive();
            return new VerifiedTransfer(value, target, acknowledged, starter, workflow);
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid("Malformed exact original catalog object identity");
        }
    }

    private SourceAuthorityMutationRequest request(DraftIntent original, String subject, CatalogAction action,
            Instant deadline) {
        var encoded = SourceCatalogIntentCodec.encodeIntent(original, subject, action, deadline);
        return SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(), deadline)
                .setCatalog(encoded.envelope()).build();
    }

    private static SourceAuthorityMutationReceipt requireReceipt(SourceAuthorityMutationRequest request,
            DraftIntent original, CatalogAction action, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (action.tag() == 5) {
            var changed = receipt.getCatalogChanged();
            if (!receipt.hasCatalogChanged() || !changed.hasRevision()
                    || changed.getRevision() != original.draft().projection().revision()
                    || !changed.hasDescriptorSha256()) throw invalid("Wrong catalog publication outcome");
            requireDigest(changed.getDescriptorSha256());
        } else {
            var progress = receipt.getCatalogConfigProgress();
            if (!receipt.hasCatalogConfigProgress() || !progress.hasAction() || !progress.hasPhase()
                    || progress.getAction() != action.tag() || progress.getPhase() != action.tag()) {
                throw invalid("Wrong catalog transfer outcome");
            }
            requireDigest(progress.getTransferSha256());
        }
        return receipt;
    }

    private static Unavailable unavailable(SourceAuthorityUnavailable value) {
        return new Unavailable(SourceAuthorityChecks.requireReason(value));
    }

    private static void requireDigest(ByteString value) {
        if (value.size() != 32 || value.equals(ZERO_DIGEST)) throw invalid("Invalid source outcome digest");
    }
}
