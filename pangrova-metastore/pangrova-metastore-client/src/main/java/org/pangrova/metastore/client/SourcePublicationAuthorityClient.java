package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Acceptance;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Preparation;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageAction;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Write;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ManagedFormatOperationIntent;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAcceptOperationIntent;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourcePrepareOperationIntent;
import org.pangrova.protocol.meta.v1.SourceQualificationOperationIntent;
import org.pangrova.protocol.meta.v1.SourceStageOperationIntent;
import org.pangrova.protocol.meta.v1.SourceTaskOperationIntent;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Original typed publication/Stage operations through the sole authenticated source-authority
 * channel. Construction of an intent never authorizes I/O. A known resolution or receipt is never a
 * new dispatch.
 */
@Internal
public final class SourcePublicationAuthorityClient {
    private static final ByteString SOURCE_SCOPE =
            ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final int MAX_REQUEST = 512 * 1024 + 4096;
    private static final int MAX_RESPONSE = 16 * 1024;
    private static final MethodDescriptor<
                    SourceAuthorityMutationRequest, SourceAuthorityMutationResponse>
            MUTATE =
                    MetaWireCodec.strict(
                            SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                            SourceAuthorityMutationResponse.parser(),
                            MAX_RESPONSE);
    private static final MethodDescriptor<
                    ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse>
            RESOLVE =
                    MetaWireCodec.strict(
                            SourceAuthorityServiceGrpc.getResolveSourceAuthorityMethod(),
                            ResolveSourceAuthorityResponse.parser(),
                            MAX_RESPONSE);

    private final Channel channel;
    private final ReadRoute route;

    SourcePublicationAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Wrong source scope");
        }
    }

    /** Caller retains the exact original operation before its one actual submission. */
    public static final class OriginalCall {
        private final SourcePublicationAuthorityClient owner;
        private final EncodedIntent intent;
        private final SourceAuthorityMutationRequest request;
        private final Write write;
        private final Preparation preparation;
        private final Acceptance acceptance;
        private final String manifestSha256;
        private final StageAction stage;
        private final TaskReceipt task;
        private final NativeReceipt nativeFormat;

        private OriginalCall(
                SourcePublicationAuthorityClient owner,
                EncodedIntent intent,
                SourceAuthorityMutationRequest request,
                Write write,
                Preparation preparation,
                Acceptance acceptance,
                String manifestSha256,
                StageAction stage,
                TaskReceipt task,
                NativeReceipt nativeFormat) {
            this.owner = owner;
            this.intent = intent;
            this.request = request;
            this.write = write;
            this.preparation = preparation;
            this.acceptance = acceptance;
            this.manifestSha256 = manifestSha256;
            this.stage = stage;
            this.task = task;
            this.nativeFormat = nativeFormat;
        }

        public ByteString operationId() {
            return intent.operationId();
        }

        public ByteString originalIntentSha256() {
            return intent.intentSha256();
        }

        public Instant originalDeadline() {
            return intent.originalDeadline();
        }
    }

    /** Freeze the elected original allocation or seal operation. */
    public OriginalCall originalPreparation(
            Write original, Preparation action, Instant absoluteDeadline) {
        var encoded = SourcePublicationIntentCodec.prepare(original, action, absoluteDeadline);
        var request =
                request(encoded)
                        .setPrepare(
                                SourcePrepareOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this, encoded, request, original, action, null, null, null, null, null);
    }

    /** Freeze the original publication CAS and expected selected native manifest. */
    public OriginalCall originalAcceptance(
            Write original,
            Acceptance action,
            String exactManifestSha256,
            ByteString operation,
            Instant absoluteDeadline) {
        SourceCatalogIntentCodec.digestBytes(exactManifestSha256);
        var encoded =
                SourcePublicationIntentCodec.accept(original, action, operation, absoluteDeadline);
        var request =
                request(encoded)
                        .setAccept(
                                SourceAcceptOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this,
                encoded,
                request,
                original,
                null,
                action,
                exactManifestSha256,
                null,
                null,
                null);
    }

    /** Freeze the original Stage transition and exact current actor identity. */
    public OriginalCall originalStage(
            Write original,
            String actualAcceptedActorCertificate,
            StageAction action,
            ByteString operation,
            Instant absoluteDeadline) {
        var encoded =
                SourcePublicationIntentCodec.stage(
                        original,
                        actualAcceptedActorCertificate,
                        action,
                        operation,
                        absoluteDeadline);
        var request =
                request(encoded)
                        .setStage(
                                SourceStageOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this, encoded, request, original, null, null, null, action, null, null);
    }

    /** Freeze the original elected task transition, including its role-specific actor. */
    public OriginalCall originalTask(
            SourceTaskIntentCodec.Plan plan,
            String actorCertificate,
            SourceTaskIntentCodec.Action action,
            ByteString operation,
            Instant absoluteDeadline) {
        var encoded =
                SourceTaskIntentCodec.task(
                        plan, actorCertificate, action, operation, absoluteDeadline);
        return taskCall(encoded, new TaskReceipt(action.tag(), action.mayEnterIo(), false));
    }

    /** Freeze the original immutable task frame transition, not a provider grant. */
    public OriginalCall originalTaskFrame(
            SourceTaskIntentCodec.Owner owner,
            SourceTaskIntentCodec.FrameRole role,
            String actorCertificate,
            SourceTaskIntentCodec.FrameAction action,
            ByteString operation,
            Instant absoluteDeadline) {
        var encoded =
                SourceTaskIntentCodec.frame(
                        owner, role, actorCertificate, action, operation, absoluteDeadline);
        return taskCall(encoded, new TaskReceipt(action.tag(), action.mayEnterIo(), true));
    }

    private OriginalCall taskCall(EncodedIntent encoded, TaskReceipt task) {
        var request =
                request(encoded)
                        .setTask(
                                SourceTaskOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(this, encoded, request, null, null, null, null, null, task, null);
    }

    /**
     * The original managed format transition uses the same one source channel and receipt path. No
     * fresh native I/O grant is returned until the selected provider admission is qualified.
     */
    public OriginalCall originalManagedFormat(
            ManagedFormatIntentCodec.Write write,
            ManagedFormatIntentCodec.Action action,
            ByteString operation,
            Instant absoluteDeadline) {
        var encoded = ManagedFormatIntentCodec.original(write, action, operation, absoluteDeadline);
        var request =
                request(encoded)
                        .setManagedFormat(
                                ManagedFormatOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this,
                encoded,
                request,
                null,
                null,
                null,
                null,
                null,
                null,
                new NativeFormatReceipt(
                        write.format(),
                        action.tag(),
                        action instanceof ManagedFormatIntentCodec.SlotEffect));
    }

    /**
     * Submit precisely the original signed native qualification artifact; no SDK permission is
     * implied.
     */
    public OriginalCall originalNativePolicy(
            ManagedFormatIntentCodec.PolicyInstall policy,
            ByteString operation,
            Instant absoluteDeadline) {
        var encoded = ManagedFormatIntentCodec.originalPolicy(policy, operation, absoluteDeadline);
        var request =
                request(encoded)
                        .setQualify(
                                SourceQualificationOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this,
                encoded,
                request,
                null,
                null,
                null,
                null,
                null,
                null,
                new NativePolicyReceipt(policy.policySha256(), policy.exclusiveNamespaceSha256()));
    }

    private sealed interface NativeReceipt permits NativeFormatReceipt, NativePolicyReceipt {}

    private record NativeFormatReceipt(
            ManagedFormatIntentCodec.Format format, int action, boolean effect)
            implements NativeReceipt {}

    private record NativePolicyReceipt(String policySha256, String exclusiveNamespaceSha256)
            implements NativeReceipt {}

    private record TaskReceipt(int tag, boolean mayEnterIo, boolean frame) {}

    public sealed interface Mutation permits Known, Entered, Unavailable {}

    public sealed interface Resolution permits Known, Missing, Unavailable {}

    public record Known(SourceAuthorityMutationReceipt receipt) implements Mutation, Resolution {}

    /** An absence observation is not an admission to replay uncertain I/O. */
    public record Missing(SourceAuthorityMissing observation) implements Resolution {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements Mutation, Resolution {}

    /**
     * Only a direct newly committed stage I/O transition, claimable once in its original live
     * workflow.
     */
    public static final class Entered implements Mutation {
        private final OriginalCall original;
        private final SourceAuthorityMutationReceipt receipt;
        private final MetaCallDeadline workflow;
        private final AtomicBoolean claimed = new AtomicBoolean();

        private Entered(
                OriginalCall original,
                SourceAuthorityMutationReceipt receipt,
                MetaCallDeadline workflow) {
            this.original = original;
            this.receipt = receipt;
            this.workflow = workflow;
        }

        /** Claim one freshly entered stage only within this original live workflow. */
        public SourceAuthorityMutationReceipt claim(
                OriginalCall expected, MetaCallDeadline current) {
            if (original != expected || workflow != current) {
                throw invalid("Foreign source stage entry");
            }
            workflow.requireLive();
            if (!claimed.compareAndSet(false, true)) {
                throw invalid("Source stage entry already claimed");
            }
            workflow.requireLive();
            return receipt;
        }
    }

    /** One original typed mutation attempt; no transport replay or automatic retry. */
    public Mutation mutate(OriginalCall original, MetaCallDeadline workflow) {
        requireOriginal(original);
        workflow.limit(original.originalDeadline());
        var result = unary(MUTATE, original.request, workflow);
        return switch (result.getResultCase()) {
            case RECEIPT -> new Known(requireReceipt(original, result.getReceipt()));
            case ENTERED -> {
                boolean stageEntered =
                        original.stage != null
                                && original.stage.mayEnterIo()
                                && result.getEntered().getKind()
                                        == SourceAuthorityEntered.Kind.STAGE;
                var expectedKind = original.task != null && original.task.frame()
                        ? SourceAuthorityEntered.Kind.STAGE
                        : SourceAuthorityEntered.Kind.TASK;
                boolean taskEntered =
                        original.task != null
                                && original.task.mayEnterIo()
                                && result.getEntered().getKind() == expectedKind;
                if (!(stageEntered || taskEntered) || !result.getEntered().hasReceipt()) {
                    throw invalid("Unexpected original source entry");
                }
                var receipt = requireReceipt(original, result.getEntered().getReceipt());
                if (Long.compareUnsigned(
                                receipt.getAppliedRevision(),
                                original.request.getRoute().getDirectoryRevision())
                        <= 0) {
                    throw invalid("Original source entry does not follow the selected route");
                }
                workflow.requireLive();
                yield new Entered(original, receipt, workflow);
            }
            case UNAVAILABLE -> unavailable(result.getUnavailable());
            default -> throw invalid("Absent original source result");
        };
    }

    /**
     * A fresh bounded status read, keeping the original operation and absolute deadline immutable.
     */
    public Resolution resolve(
            OriginalCall original, Instant statusDeadline, MetaCallDeadline workflow) {
        requireOriginal(original);
        workflow.limit(statusDeadline);
        var result =
                unary(
                        RESOLVE,
                        ResolveSourceAuthorityRequest.newBuilder()
                                .setOriginal(original.request)
                                .setStatusDeadline(instant(statusDeadline))
                                .build(),
                        workflow);
        return switch (result.getResultCase()) {
            case RECEIPT -> new Known(requireReceipt(original, result.getReceipt()));
            case MISSING ->
                new Missing(requireMissing(original, statusDeadline, result.getMissing()));
            case UNAVAILABLE -> unavailable(result.getUnavailable());
            default -> throw invalid("Absent original source status");
        };
    }

    private SourceAuthorityMutationRequest.Builder request(EncodedIntent original) {
        return SourceAuthorityMutationRequest.newBuilder()
                .setRoute(route)
                .setOperationId(original.operationId())
                .setIntentSha256(original.intentSha256())
                .setAbsoluteDeadline(instant(original.originalDeadline()));
    }

    private void requireOriginal(OriginalCall original) {
        if (original == null || original.owner != this) {
            throw invalid("Foreign original source channel");
        }
    }

    private static SourceAuthorityMutationReceipt requireReceipt(
            OriginalCall original, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(original.request, receipt);
        if (original.preparation instanceof SourcePublicationIntentCodec.Allocate) {
            if (!receipt.hasAllocated()) throw invalid("Wrong allocation receipt");
            SourceAuthorityChecks.digest(receipt.getAllocated().getAllocationSha256());
        } else if (original.preparation instanceof SourcePublicationIntentCodec.Seal seal) {
            if (!receipt.hasPrepared()
                    || !SourceAuthorityChecks.digestMatches(
                            seal.selectedStageSha256(), receipt.getPrepared().getStageSha256())) {
                throw invalid("Wrong original preparation seal");
            }
            SourceAuthorityChecks.digest(receipt.getPrepared().getAllocationSha256());
            SourceAuthorityChecks.digest(receipt.getPrepared().getCandidateSha256());
        } else if (original.acceptance != null) {
            var value = receipt.getAccepted();
            if (!receipt.hasAccepted()
                    || !value.hasVersion()
                    || !value.hasHeadRevision()
                    || value.getVersion() != Math.addExact(original.write.baseVersion(), 1)
                    || value.getHeadRevision()
                            != Math.addExact(original.write.baseHeadRevision(), 1)
                    || !SourceAuthorityChecks.digestMatches(
                            original.acceptance.candidateSha256(), value.getNativeRootSha256())
                    || !SourceAuthorityChecks.digestMatches(
                            original.manifestSha256, value.getManifestSha256())) {
                throw invalid("Wrong original accepted native root");
            }
        } else if (original.stage != null) {
            var value = receipt.getStageProgress();
            if (!receipt.hasStageProgress()
                    || !value.hasAction()
                    || !value.hasPhase()
                    || value.getAction() != original.stage.tag()
                    || !stagePhase(original.stage, value.getPhase())
                    || value.hasOrdinal() != original.stage.ordinal().isPresent()
                    || value.hasOrdinal()
                            && value.getOrdinal() != original.stage.ordinal().orElseThrow()) {
                throw invalid("Wrong original stage receipt");
            }
            SourceAuthorityChecks.digest(value.getStateSha256());
        } else if (original.task != null) {
            var value = receipt.getTaskProgress();
            if (!receipt.hasTaskProgress()
                    || !value.hasAction()
                    || value.getAction() != original.task.tag()) {
                throw invalid("Wrong exact original task receipt");
            }
            SourceAuthorityChecks.digest(value.getStateSha256());
        } else if (original.nativeFormat instanceof NativeFormatReceipt nativeFormat) {
            var value = receipt.getManagedFormat();
            if (!receipt.hasManagedFormat()
                    || !value.hasAction()
                    || value.getFormatValue() != nativeFormat.format().tag()
                    || value.getAction() != nativeFormat.action()
                    || value.hasEffectStateSha256() != nativeFormat.effect()) {
                throw invalid("Wrong exact original managed format receipt");
            }
            SourceAuthorityChecks.digest(value.getJournalSha256());
            SourceAuthorityChecks.digest(value.getHeadSha256());
            if (value.hasEffectStateSha256()) {
                SourceAuthorityChecks.digest(value.getEffectStateSha256());
            }
        } else if (original.nativeFormat instanceof NativePolicyReceipt policy) {
            var value = receipt.getNativeProofPolicyQualified();
            if (!receipt.hasNativeProofPolicyQualified()
                    || !SourceAuthorityChecks.digestMatches(
                            policy.policySha256(), value.getPolicySha256())
                    || !SourceAuthorityChecks.digestMatches(
                            policy.exclusiveNamespaceSha256(), value.getExclusiveNamespaceSha256())) {
                throw invalid("Wrong original native policy receipt");
            }
            SourceAuthorityChecks.digest(value.getCustodyRootSha256());
        } else throw invalid("Unknown original source outcome");
        return receipt;
    }

    private static boolean stagePhase(StageAction action, int phase) {
        return switch (action.tag()) {
            case 1, 10 -> phase == 1;
            case 2, SourcePublicationIntentCodec.FRAME_START -> phase == 2;
            case 3, 4, 5 -> phase == 2 || phase == 3;
            case 6, SourcePublicationIntentCodec.FRAME_ACK -> phase == 3;
            case 7, SourcePublicationIntentCodec.FRAME_VERIFY -> phase == 4;
            case 8 -> phase == 5;
            case 9 -> phase == 6;
            default -> false;
        };
    }

    private static SourceAuthorityMissing requireMissing(
            OriginalCall original, Instant deadline, SourceAuthorityMissing missing) {
        var cut = missing.getApplied();
        if (!missing.getOperationId().equals(original.operationId())
                || !missing.getIntentSha256().equals(original.originalIntentSha256())
                || !missing.hasApplied()
                || !cut.hasTerm()
                || !cut.hasNodeId()
                || !cut.hasIndex()
                || cut.getIndex() == 0
                || Long.compareUnsigned(
                                cut.getIndex(), original.request.getRoute().getDirectoryRevision())
                        < 0
                || !missing.hasObservedAt()
                || !CurrentAnchorReplyCodec.decodeInstant(missing.getObservedAt())
                        .isBefore(deadline)
                || CurrentAnchorReplyCodec.decodeInstant(missing.getObservedAt())
                        .isAfter(Instant.now())) {
            throw invalid("Wrong exact original source absence");
        }
        return missing;
    }

    private static Unavailable unavailable(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED
                || reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED) {
            throw invalid("Unknown source status");
        }
        return new Unavailable(reason);
    }

    private <Q extends Message, S extends Message> S unary(
            MethodDescriptor<Q, S> method, Q request, MetaCallDeadline workflow) {
        if (request.getSerializedSize() > MAX_REQUEST) {
            throw new IllegalArgumentException("Source request bound");
        }
        var response =
                ClientCalls.blockingUnaryCall(
                        channel,
                        method,
                        CallOptions.DEFAULT.withDeadlineAfter(
                                workflow.remainingNanos(), TimeUnit.NANOSECONDS),
                        request);
        workflow.requireLive();
        return response;
    }

    private static AnchorInstant instant(Instant value) {
        return AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond())
                .setNano(value.getNano())
                .build();
    }

    private static RuntimeException invalid(String message) {
        return SourceAuthorityChecks.invalid(message);
    }
}
