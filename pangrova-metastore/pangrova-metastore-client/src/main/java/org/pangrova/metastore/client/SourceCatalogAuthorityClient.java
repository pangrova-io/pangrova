package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogAction;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.protocol.meta.v1.AnchorInstant;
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
import org.pangrova.protocol.meta.v1.SourceCatalogOperationIntent;
import org.pangrova.protocol.meta.v1.SourceFileAclCheck;
import org.pangrova.protocol.meta.v1.SourceFileAclObject;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Original catalog transactions on the sole current authenticated Meta channel. No automatic retries. */
@Internal
public final class SourceCatalogAuthorityClient {
    private static final int MAX_FRAME = 512 * 1024;
    private static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> MUTATE =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                    SourceAuthorityMutationResponse.parser(), MAX_FRAME);
    private static final MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse> RESOLVE =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getResolveSourceAuthorityMethod(),
                    ResolveSourceAuthorityResponse.parser(), MAX_FRAME);
    private static final int MAX_READ_FRAME = 16 * 1024;
    private static final int MAX_CATALOG_ACL_FRAME = 4 * 1024 * 1024;
    private static final int MAX_CATALOG_ACL_REQUEST = 16 * 1024;
    private static final long MAX_CONFIG_BYTES = 4 * 1024 * 1024;
    private static final MethodDescriptor<ReadCatalogConfigTransferRequest, ReadCatalogConfigTransferResponse> READ =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getReadCatalogConfigTransferMethod(),
                    ReadCatalogConfigTransferResponse.parser(), MAX_READ_FRAME);
    private static final MethodDescriptor<ReadSourceCatalogAclRequest, ReadSourceCatalogAclResponse>
            READ_CATALOG_ACL = MetaWireCodec.strict(
                    SourceAuthorityServiceGrpc.getReadSourceCatalogAclMethod(),
                    ReadSourceCatalogAclResponse.parser(), MAX_CATALOG_ACL_FRAME);
    private final Channel channel;
    private final ReadRoute route;

    SourceCatalogAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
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
    public record Committed(SourceAuthorityMutationReceipt receipt) implements MutationResult, ResolutionResult {}

    /** Only a genuinely new committed START may return this one-shot outcome. */
    public static final class Entered implements MutationResult {
        private final SourceAuthorityMutationReceipt receipt;
        private final MetaCallDeadline workflow;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private Entered(SourceAuthorityMutationReceipt receipt, MetaCallDeadline workflow) {
            this.receipt = receipt;
            this.workflow = workflow;
        }

        public SourceAuthorityMutationReceipt receipt() { return receipt; }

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
    public record Missing(SourceAuthorityMissing observation) implements ResolutionResult {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements MutationResult, ResolutionResult, TransferRead, CatalogAclResult {}

    /** Perform the exact original action without automatically retrying an uncertain result. */
    public MutationResult mutate(DraftIntent original, String subject, CatalogAction action,
            Instant originalDeadline, MetaCallDeadline workflow) {
        workflow.limit(originalDeadline);
        var request = request(original, subject, action, originalDeadline);
        var response = unary(MUTATE, request, workflow);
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
        var response = unary(RESOLVE, ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                .setStatusDeadline(instant(statusDeadline)).build(), statusWorkflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> new Committed(requireReceipt(request, original, action, response.getReceipt()));
            case MISSING -> new Missing(requireMissing(request, statusDeadline, response.getMissing()));
            case UNAVAILABLE -> unavailable(response.getUnavailable());
            default -> throw invalid("Absent source resolution result");
        };
    }

    public sealed interface TransferRead permits VerifiedTransfer, Unavailable {}

    /** Exact selected current original slot. Custody-only proof never gives permission for new SDK I/O. */
    public static final class VerifiedTransfer implements TransferRead {
        private final CatalogConfigTransferObservation observation;
        private final ObjectTarget target;
        private final Optional<ObjectRef> acknowledged;
        private final Optional<SourceCatalogIntentCodec.ProviderActor> originalStarter;
        private final MetaCallDeadline workflow;

        private VerifiedTransfer(CatalogConfigTransferObservation observation, ObjectTarget target,
                Optional<ObjectRef> acknowledged, Optional<SourceCatalogIntentCodec.ProviderActor> originalStarter,
                MetaCallDeadline workflow) {
            this.observation = observation;
            this.target = target;
            this.acknowledged = acknowledged;
            this.originalStarter = originalStarter;
            this.workflow = workflow;
        }

        public CatalogConfigTransferObservation observation() { return observation; }
        public ObjectTarget target() { return target; }
        public Optional<ObjectRef> acknowledged() { return acknowledged; }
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
        var response = unary(READ, ReadCatalogConfigTransferRequest.newBuilder().setOriginal(request)
                .setStatusDeadline(instant(statusDeadline)).setPurpose(purpose).build(), workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing original catalog transfer observation");
        return requireTransfer(original, action, response.getObservation(), statusDeadline, purpose,
                expectedPolicySha256, expectedAcceptanceSha256, workflow);
    }

    /**
     * Read the exact current effective catalog/ACL view for one SQL session
     * tenant/principal. The selected mTLS actor is the only caller identity;
     * unavailable or denied authority is never an empty or permissive view.
     */
    public CatalogAclResult readCatalogAcl(String tenant, String principal,
            Optional<SourceCatalogAclView.Check> check, OptionalLong expectedAuthorizationRevision,
            Instant absoluteDeadline, MetaCallDeadline workflow) {
        SourceCatalogAclView.requireText(tenant, "tenant", 1024);
        SourceCatalogAclView.requireText(principal, "principal", 1024);
        Objects.requireNonNull(check, "check");
        Objects.requireNonNull(expectedAuthorizationRevision, "expectedAuthorizationRevision");
        Objects.requireNonNull(absoluteDeadline, "absoluteDeadline");
        Objects.requireNonNull(workflow, "workflow");
        if (expectedAuthorizationRevision.isPresent() && expectedAuthorizationRevision.getAsLong() <= 0) {
            throw new IllegalArgumentException("Invalid expected authorization revision");
        }
        workflow.limit(absoluteDeadline);
        var builder = ReadSourceCatalogAclRequest.newBuilder().setRoute(route).setTenant(tenant)
                .setPrincipal(principal).setAbsoluteDeadline(instant(absoluteDeadline));
        if (check.isPresent()) {
            var selected = check.orElseThrow();
            builder.setPrivilege(protoPrivilege(selected.privilege())).setCatalog(selected.catalog());
            if (selected.schema() != null) builder.setSchema(selected.schema());
            if (selected.table() != null) builder.setTable(selected.table());
        }
        if (expectedAuthorizationRevision.isPresent()) {
            builder.setExpectedAuthorizationRevision(expectedAuthorizationRevision.getAsLong());
        }
        var request = builder.build();
        if (request.getSerializedSize() > MAX_CATALOG_ACL_REQUEST) {
            throw new IllegalArgumentException("Effective catalog ACL request exceeds bounded frame");
        }
        var response = unary(READ_CATALOG_ACL, request, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing effective catalog ACL observation");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete effective catalog ACL observation");
        }
        Instant observed = SourceAuthorityChecks.requireReadCut(route, value.getRoute(),
                value.getApplied(), value.getObservedAt(), absoluteDeadline);
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(value.getObservationExpiresAt());
        if (!observed.isBefore(expires) || expires.isAfter(absoluteDeadline)
                || expires.isAfter(observed.plusSeconds(5)) || !Instant.now().isBefore(expires)) {
            throw invalid("Invalid effective catalog ACL observation lifetime");
        }
        try {
            var observation = SourceCatalogAclView.decode(value, tenant, principal,
                    check.orElse(null));
            workflow.limit(expires);
            return new VerifiedCatalogAcl(observation, workflow);
        } catch (IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed effective catalog ACL observation")
                    .withCause(malformed).asRuntimeException();
        }
    }

    /**
     * Read the exact current effective ACL view for one tenant/principal and
     * an optional FILE/Stage/storage-profile target. When {@code tenant} is
     * empty, the server resolves the unique current active membership for the
     * principal inside the same pinned selected snapshot. The selected mTLS
     * actor remains the only caller identity.
     */
    public CatalogAclResult readFileAcl(java.util.Optional<String> tenant, String principal,
            java.util.Optional<SourceCatalogAclView.FileCheck> check,
            OptionalLong expectedAuthorizationRevision, Instant absoluteDeadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(check, "check");
        Objects.requireNonNull(expectedAuthorizationRevision, "expectedAuthorizationRevision");
        Objects.requireNonNull(absoluteDeadline, "absoluteDeadline");
        Objects.requireNonNull(workflow, "workflow");
        if (tenant.isPresent()) {
            SourceCatalogAclView.requireText(tenant.orElseThrow(), "tenant", 1024);
        }
        SourceCatalogAclView.requireText(principal, "principal", 1024);
        if (expectedAuthorizationRevision.isPresent() && expectedAuthorizationRevision.getAsLong() <= 0) {
            throw new IllegalArgumentException("Invalid expected authorization revision");
        }
        workflow.limit(absoluteDeadline);
        var builder = ReadSourceCatalogAclRequest.newBuilder().setRoute(route).setPrincipal(principal)
                .setAbsoluteDeadline(instant(absoluteDeadline));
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
        if (expectedAuthorizationRevision.isPresent()) {
            builder.setExpectedAuthorizationRevision(expectedAuthorizationRevision.getAsLong());
        }
        var request = builder.build();
        if (request.getSerializedSize() > MAX_CATALOG_ACL_REQUEST) {
            throw new IllegalArgumentException("Effective catalog ACL request exceeds bounded frame");
        }
        var response = unary(READ_CATALOG_ACL, request, workflow);
        if (response.hasUnavailable()) return unavailable(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing effective catalog ACL observation");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete effective catalog ACL observation");
        }
        Instant observed = SourceAuthorityChecks.requireReadCut(route, value.getRoute(),
                value.getApplied(), value.getObservedAt(), absoluteDeadline);
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(value.getObservationExpiresAt());
        if (!observed.isBefore(expires) || expires.isAfter(absoluteDeadline)
                || expires.isAfter(observed.plusSeconds(5)) || !Instant.now().isBefore(expires)) {
            throw invalid("Invalid effective catalog ACL observation lifetime");
        }
        try {
            var observation = SourceCatalogAclView.decodeFile(value, tenant.orElse(null), principal,
                    check.orElse(null));
            workflow.limit(expires);
            return new VerifiedCatalogAcl(observation, workflow);
        } catch (IllegalArgumentException malformed) {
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
        SourceAuthorityChecks.requireCut(route, value.getRoute(), value.getApplied(), value.hasCellRevision(),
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
            ObjectTarget target = ImmutableRootRefCodec.decodeTarget(value.getCanonicalImmutableTarget().toByteArray(),
                    MAX_CONFIG_BYTES);
            if (!target.equals(original.draft().target())) throw invalid("Changed original catalog target");
            var acknowledged = Optional.<ObjectRef>empty();
            if (phase >= 3) {
                ObjectRef ref = ImmutableRootRefCodec.decodeObject(value.getCanonicalAcknowledgedRef().toByteArray(),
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
        return SourceAuthorityMutationRequest.newBuilder().setRoute(route).setOperationId(encoded.operationId())
                .setIntentSha256(encoded.intentSha256()).setAbsoluteDeadline(instant(deadline))
                .setCatalog(SourceCatalogOperationIntent.newBuilder()
                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody())).build();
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

    private static SourceAuthorityMissing requireMissing(SourceAuthorityMutationRequest request, Instant statusDeadline,
            SourceAuthorityMissing missing) {
        var log = missing.getApplied();
        if (!missing.getOperationId().equals(request.getOperationId())
                || !missing.getIntentSha256().equals(request.getIntentSha256())
                || !missing.hasApplied() || !log.hasTerm() || !log.hasNodeId() || !log.hasIndex()
                || log.getIndex() == 0
                || Long.compareUnsigned(log.getIndex(), request.getRoute().getDirectoryRevision()) < 0
                || !missing.hasObservedAt()
                || !CurrentAnchorReplyCodec.decodeInstant(missing.getObservedAt()).isBefore(statusDeadline)
                || CurrentAnchorReplyCodec.decodeInstant(missing.getObservedAt()).isAfter(Instant.now())) {
            throw invalid("Wrong exact source absence observation");
        }
        return missing;
    }

    private static Unavailable unavailable(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) throw invalid("Unknown source rejection");
        return new Unavailable(reason);
    }

    private static void requireDigest(ByteString value) {
        if (value.size() != 32 || value.equals(ZERO_DIGEST)) throw invalid("Invalid source outcome digest");
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline deadline) {
        if (request.getSerializedSize() > MAX_FRAME) throw new IllegalArgumentException("Source frame bound");
        var response = ClientCalls.blockingUnaryCall(channel, method, CallOptions.DEFAULT
                .withDeadlineAfter(deadline.remainingNanos(), TimeUnit.NANOSECONDS), request);
        deadline.requireLive();
        return response;
    }

    private static AnchorInstant instant(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
