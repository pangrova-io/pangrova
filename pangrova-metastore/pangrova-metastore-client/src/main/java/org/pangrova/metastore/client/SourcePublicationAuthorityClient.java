package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Acceptance;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Preparation;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageAction;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Write;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ManagedFormatOperationIntent;
import org.pangrova.protocol.meta.v1.ManagedIcebergOperationIntent;
import org.pangrova.protocol.meta.v1.OriginalTaskFrameReference;
import org.pangrova.protocol.meta.v1.OriginalTaskPartition;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RegisterOriginalSourceTaskRequest;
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

import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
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
    private static final int MAX_REGISTER_REQUEST = 8 * 1024 * 1024;
    private static final int MAX_RESPONSE = 16 * 1024;
    private static final long BYTE_MASK_LONG = 0xffL;
    private static final byte[] TASK_REGISTRATION_OP_DOMAIN =
            "PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0"
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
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
    private static final MethodDescriptor<
                    RegisterOriginalSourceTaskRequest, SourceAuthorityMutationResponse>
            REGISTER_ORIGINAL_TASK =
                    MetaWireCodec.strict(
                            SourceAuthorityServiceGrpc.getRegisterOriginalSourceTaskMethod(),
                            SourceAuthorityMutationResponse.parser(),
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
        private final ManagedIcebergCatalogIntentCodec.Intent managedIceberg;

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
            this(owner, intent, request, write, preparation, acceptance, manifestSha256, stage, task,
                    nativeFormat, null);
        }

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
                NativeReceipt nativeFormat,
                ManagedIcebergCatalogIntentCodec.Intent managedIceberg) {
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
            this.managedIceberg = managedIceberg;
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

    /** Freeze one bounded managed native catalog pointer/binding action. */
    public OriginalCall originalManagedIceberg(
            ManagedIcebergCatalogIntentCodec.Intent intent,
            ByteString operation,
            Instant absoluteDeadline) {
        Objects.requireNonNull(intent, "managed Iceberg intent");
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent, operation, absoluteDeadline);
        var request =
                request(encoded)
                        .setManagedIceberg(
                                ManagedIcebergOperationIntent.newBuilder()
                                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                        .build();
        return new OriginalCall(
                this, encoded, request, null, null, null, null, null, null, null, intent);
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

    /** Exact original task-selection inputs, including externally uploaded immutable frames. */
    public record OriginalTaskRegistration(
            String executionId,
            String taskId,
            String workerId,
            byte[] taskRequest,
            byte[] admissionSeal,
            byte[] originalWriteBinding,
            byte[] authorizationReceiptSha256,
            ObjectRef writeBindingFrame,
            ObjectRef requestFrame,
            List<Partition> partitions,
            Instant absoluteDeadline) {
        public OriginalTaskRegistration {
            if (executionId == null || executionId.isBlank() || executionId.length() > 128
                    || taskId == null || taskId.isBlank() || taskId.length() > 128
                    || workerId == null || workerId.isBlank() || workerId.length() > 128
                    || absoluteDeadline == null || writeBindingFrame == null || requestFrame == null) {
                throw new IllegalArgumentException("Original source task registration requires exact bounded identity");
            }
            taskRequest = Objects.requireNonNull(taskRequest, "taskRequest").clone();
            admissionSeal = Objects.requireNonNull(admissionSeal, "admissionSeal").clone();
            originalWriteBinding = Objects.requireNonNull(originalWriteBinding, "originalWriteBinding").clone();
            authorizationReceiptSha256 =
                    Objects.requireNonNull(authorizationReceiptSha256, "authorizationReceiptSha256").clone();
            if (taskRequest.length == 0 || taskRequest.length > 16 * 1024 * 1024
                    || originalWriteBinding.length == 0 || originalWriteBinding.length > 16 * 1024 * 1024
                    || admissionSeal.length == 0 || admissionSeal.length > 64 * 1024
                    || authorizationReceiptSha256.length != 32
                    || java.util.Arrays.equals(authorizationReceiptSha256, new byte[32])) {
                throw new IllegalArgumentException("Original source task registration exceeds its exact frame bounds");
            }
            partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
            if (partitions.isEmpty() || partitions.size() > 256) {
                throw new IllegalArgumentException(
                        "Original source task registration requires its exact partition roster");
            }
            Partition previous = null;
            for (Partition partition : partitions) {
                if (partition == null || partition.stage < 0 || partition.partition < 0
                        || previous != null && previous.compareTo(partition) >= 0) {
                    throw new IllegalArgumentException("Original source task partitions must be sorted and unique");
                }
                previous = partition;
            }
            requireFrame(writeBindingFrame);
            requireFrame(requestFrame);
        }

        @Override
        public byte[] taskRequest() { return taskRequest.clone(); }
        @Override
        public byte[] admissionSeal() { return admissionSeal.clone(); }
        @Override
        public byte[] originalWriteBinding() { return originalWriteBinding.clone(); }
        @Override
        public byte[] authorizationReceiptSha256() { return authorizationReceiptSha256.clone(); }
    }

    /** One original planner partition selected by the exact source task plan. */
    public record Partition(int stage, int partition) implements Comparable<Partition> {
        public Partition {
            if (stage < 0 || partition < 0) {
                throw new IllegalArgumentException("Original source task partition must be non-negative");
            }
        }

        @Override
        public int compareTo(Partition other) {
            int stageCompare = Integer.compare(stage, other.stage);
            return stageCompare == 0 ? Integer.compare(partition, other.partition) : stageCompare;
        }
    }

    public sealed interface TaskRegistration permits TaskRegistered, Unavailable {}

    public record TaskRegistered(SourceAuthorityMutationReceipt receipt) implements TaskRegistration {
        public TaskRegistered {
            Objects.requireNonNull(receipt, "receipt");
        }
    }

    /**
     * One exact original SourceAuthority task registration through the same
     * selected source-authority channel. The server independently verifies the
     * canonical request/seal/write binding and current source/owner/Worker state.
     */
    public TaskRegistration registerOriginalTask(
            OriginalTaskRegistration original, MetaCallDeadline workflow) {
        Objects.requireNonNull(original, "original");
        Objects.requireNonNull(workflow, "workflow");
        var request = registrationRequest(original);
        if (request.getSerializedSize() > MAX_REGISTER_REQUEST) {
            throw new IllegalArgumentException("Original source task registration request bound");
        }
        var operationId = registrationOperationId(request);
        workflow.limit(original.absoluteDeadline());
        var result = unary(REGISTER_ORIGINAL_TASK, request, workflow, MAX_REGISTER_REQUEST);
        return switch (result.getResultCase()) {
            case RECEIPT -> new TaskRegistered(requireRegistrationReceipt(
                    result.getReceipt(), operationId, original.absoluteDeadline(), request.getRoute()));
            case UNAVAILABLE -> unavailable(result.getUnavailable());
            default -> throw invalid("Absent original source task registration result");
        };
    }

    private RegisterOriginalSourceTaskRequest registrationRequest(OriginalTaskRegistration original) {
        var builder = RegisterOriginalSourceTaskRequest.newBuilder()
                .setRoute(route)
                .setAbsoluteDeadline(instant(original.absoluteDeadline()))
                .setExecutionId(original.executionId())
                .setTaskId(original.taskId())
                .setWorkerId(original.workerId())
                .setTaskRequest(ByteString.copyFrom(original.taskRequest()))
                .setAdmissionSeal(ByteString.copyFrom(original.admissionSeal()))
                .setOriginalWriteBinding(ByteString.copyFrom(original.originalWriteBinding()))
                .setAuthorizationReceiptSha256(ByteString.copyFrom(original.authorizationReceiptSha256()))
                .setWriteBindingFrame(frame(original.writeBindingFrame()))
                .setRequestFrame(frame(original.requestFrame()));
        for (Partition partition : original.partitions()) {
            builder.addPartitions(OriginalTaskPartition.newBuilder()
                    .setStage(partition.stage()).setPartition(partition.partition()));
        }
        return builder.build();
    }

    private static OriginalTaskFrameReference frame(ObjectRef value) {
        var revision = value.revision();
        int provider = revision.provider() == StorageType.S3 ? 1
                : revision.provider() == StorageType.OSS ? 2 : 0;
        if (provider == 0 || revision.sizeBytes() <= 0 || revision.sizeBytes() > 16L * 1024 * 1024) {
            throw new IllegalArgumentException("Original task frame requires an exact bounded S3 or OSS revision");
        }
        return OriginalTaskFrameReference.newBuilder()
                .setProvider(provider)
                .setScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(revision.scopeSha256())))
                .setObjectKey(revision.objectKey())
                .setVersionId(revision.versionId())
                .setSizeBytes(revision.sizeBytes())
                .setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(value.contentSha256())))
                .build();
    }

    private static void requireFrame(ObjectRef value) {
        if (value == null) throw new IllegalArgumentException("Original task frame is required");
        var revision = value.revision();
        if (revision.sizeBytes() <= 0 || revision.sizeBytes() > 16L * 1024 * 1024
                || revision.provider() != StorageType.S3 && revision.provider() != StorageType.OSS) {
            throw new IllegalArgumentException("Original task frame requires an exact bounded S3 or OSS revision");
        }
        HexFormat.of().parseHex(revision.scopeSha256());
        HexFormat.of().parseHex(value.contentSha256());
    }

    private static ByteString registrationOperationId(RegisterOriginalSourceTaskRequest request) {
        var digest = Sha256Digests.sha256();
        digest.update(TASK_REGISTRATION_OP_DOMAIN);
        try (var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            var coded = CodedOutputStream.newInstance(sink);
            coded.useDeterministicSerialization();
            request.writeTo(coded);
            coded.flush();
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode exact original source task selection", failure);
        }
        return ByteString.copyFrom(digest.digest());
    }

    private static SourceAuthorityMutationReceipt requireRegistrationReceipt(
            SourceAuthorityMutationReceipt receipt, ByteString operationId, Instant deadline, ReadRoute route) {
        if (!receipt.getOperationId().equals(operationId)
                || receipt.getIntentSha256().size() != 32
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(instant(deadline))
                || !receipt.hasAppliedRevision()
                || Long.compareUnsigned(receipt.getAppliedRevision(), route.getDirectoryRevision()) <= 0
                || !receipt.hasTaskProgress()
                || !receipt.getTaskProgress().hasAction()
                || receipt.getTaskProgress().getAction() != 5) {
            throw invalid("Original source task receipt does not bind its exact registration");
        }
        SourceAuthorityChecks.digest(receipt.getIntentSha256());
        SourceAuthorityChecks.digest(receipt.getTaskProgress().getStateSha256());
        return receipt;
    }

    public sealed interface Mutation permits Known, Entered, Unavailable {}

    public sealed interface Resolution permits Known, Missing, Unavailable {}

    public record Known(SourceAuthorityMutationReceipt receipt) implements Mutation, Resolution {}

    /** An absence observation is not an admission to replay uncertain I/O. */
    public record Missing(SourceAuthorityMissing observation) implements Resolution {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason)
            implements Mutation, Resolution, TaskRegistration {}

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
        } else if (original.managedIceberg != null) {
            var value = receipt.getManagedIcebergCatalog();
            if (!receipt.hasManagedIcebergCatalog()
                    || value.getAction() == 0
                    || value.getNamespaceRevision() == 0
                    || !ManagedIcebergCatalogIntentCodec.matches(
                            original.managedIceberg.action(), value.getAction(), value.getCatalog(),
                            original.managedIceberg.catalog(), value.getNamespace(), value.getTable(),
                            uuidHex(value.getTableUuid()), value.getNamespaceRevision(),
                            value.getHeadRevision(), value.getMetadataLocation())) {
                throw invalid("Wrong exact managed Iceberg catalog receipt");
            }
            if (value.getTableUuid().size() != 16 && !value.getTableUuid().isEmpty()) {
                throw invalid("Wrong managed Iceberg catalog table UUID");
            }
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

    private static String uuidHex(ByteString value) {
        if (value.isEmpty()) return "";
        if (value.size() != 16) throw invalid("Invalid managed Iceberg catalog table UUID");
        byte[] raw = value.toByteArray();
        long most = 0;
        long least = 0;
        for (int i = 0; i < 8; i++) {
            most = most << 8 | raw[i] & BYTE_MASK_LONG;
            least = least << 8 | raw[i + 8] & BYTE_MASK_LONG;
        }
        return new java.util.UUID(most, least).toString();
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
                || !missing.hasObservedAt()) {
            throw invalid("Wrong exact original source absence");
        }
        Instant observed;
        try {
            observed = CurrentAnchorReplyCodec.decodeInstant(missing.getObservedAt());
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw Status.DATA_LOSS.withDescription("Invalid original source absence timestamp")
                    .withCause(malformed).asRuntimeException();
        }
        if (!observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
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
        return unary(method, request, workflow, MAX_REQUEST);
    }

    private <Q extends Message, S extends Message> S unary(
            MethodDescriptor<Q, S> method, Q request, MetaCallDeadline workflow, int maxRequestBytes) {
        if (request.getSerializedSize() > maxRequestBytes) {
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
