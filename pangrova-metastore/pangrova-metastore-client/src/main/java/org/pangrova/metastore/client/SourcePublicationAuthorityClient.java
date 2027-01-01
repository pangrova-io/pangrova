package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;

import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Acceptance;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Preparation;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.StageAction;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.Write;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.meta.v1.FinishOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.RecordOriginalStageResultRequest;
import org.pangrova.protocol.meta.v1.OriginalTaskFrameReference;
import org.pangrova.protocol.meta.v1.OriginalTaskPartition;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RegisterOriginalSourceTaskRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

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
    private static final int NANOS_PER_MILLISECOND = 1_000_000;
    private static final long BYTE_MASK_LONG = 0xffL;
    private static final byte[] TASK_REGISTRATION_OP_DOMAIN =
            "PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0"
                    .getBytes(StandardCharsets.US_ASCII);
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> MUTATE =
            SourceAuthorityChecks.mutationMethod(MAX_RESPONSE);
    private static final MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse> RESOLVE =
            SourceAuthorityChecks.resolutionMethod(MAX_RESPONSE);
    private static final MethodDescriptor<
                    RegisterOriginalSourceTaskRequest, SourceAuthorityMutationResponse>
            REGISTER_ORIGINAL_TASK =
                    MetaWireCodec.boundedResponse(
                            SourceAuthorityServiceGrpc.getRegisterOriginalSourceTaskMethod(),
                            SourceAuthorityMutationResponse.parser(),
                            MAX_RESPONSE);

    private static final MethodDescriptor<FinishOriginalSourceTaskRequest, SourceAuthorityMutationResponse> FINISH_ORIGINAL_TASK =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getFinishOriginalSourceTaskMethod(),
                    SourceAuthorityMutationResponse.parser(), MAX_RESPONSE);
    private static final MethodDescriptor<RecordOriginalStageResultRequest, SourceAuthorityMutationResponse> ORIGINAL_STAGE_RESULT =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getRecordOriginalStageResultMethod(),
                    SourceAuthorityMutationResponse.parser(), MAX_RESPONSE);
    private static final byte[] STAGE_RESULT_DOMAIN = "PANGROVA-META-ORIGINAL-NATIVE-STAGE-RESULT-V17\0"
            .getBytes(StandardCharsets.US_ASCII);
    private static final byte[] TASK_FINISH_DOMAIN = "PANGROVA-META-ORIGINAL-SOURCE-TASK-FINISH-OP-V17\0"
            .getBytes(StandardCharsets.US_ASCII);

    private final Channel channel;
    private final ReadRoute route;

    SourcePublicationAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Wrong source scope");
        }
    }

    /** Training definitions and their source holds are one logical row. */
    public TrainingDatasetClient trainingDatasets() {
        return new TrainingDatasetClient(channel, route);
    }

    public FeatureCatalogClient featureCatalog() {
        return new FeatureCatalogClient(channel, route);
    }

    /** Ordinary physical files are owned by the source publication group. */
    public LanceOrdinarySlotClient ordinarySlots() {
        return new LanceOrdinarySlotClient(channel, route);
    }

    /** Bound format declarations share the publication route and authenticated channel. */
    public LanceNamespaceClient lanceNamespaces() {
        return new LanceNamespaceClient(channel, route);
    }

    public LanceBlobReaderClient originalBlobReaders() {return new LanceBlobReaderClient(channel,route);}

    public LanceDeclarationClient lanceDeclarations() {
        return new LanceDeclarationClient(channel, route);
    }

    /** Caller retains the exact original operation before its one actual submission. */
    public static final class OriginalCall {
        private final SourcePublicationAuthorityClient owner;
        private final SourceMutationDispatch dispatch = new SourceMutationDispatch();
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
        var request = request(encoded).setPrepare(encoded.envelope()).build();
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
        return originalAcceptance(original, action, exactManifestSha256, null, operation, absoluteDeadline);
    }

    public OriginalCall originalAcceptance(Write original, Acceptance action, String exactManifestSha256,
            WriteQualityRules.Permit genesis, ByteString operation, Instant absoluteDeadline) {
        SourceCatalogIntentCodec.digestBytes(exactManifestSha256);
        var encoded = SourcePublicationIntentCodec.accept(original, action, genesis, operation, absoluteDeadline);
        var request = request(encoded).setAccept(encoded.envelope()).build();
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
        var request = request(encoded).setStage(encoded.envelope()).build();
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
        var request = request(encoded).setTask(encoded.envelope()).build();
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
        var request = request(encoded).setManagedFormat(encoded.envelope()).build();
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
                        action instanceof ManagedFormatIntentCodec.SlotEffect || action instanceof ManagedFormatIntentCodec.BoundEffect,
                        action instanceof ManagedFormatIntentCodec.BoundEffect && action.tag()==6));
    }

    /** Freeze one bounded managed native catalog pointer/binding action. */
    public OriginalCall originalManagedIceberg(
            ManagedIcebergCatalogIntentCodec.Intent intent,
            ByteString operation,
            Instant absoluteDeadline) {
        Objects.requireNonNull(intent, "managed Iceberg intent");
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent, operation, absoluteDeadline);
        var request = request(encoded).setManagedIceberg(encoded.envelope()).build();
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
        var request = request(encoded).setQualify(encoded.envelope()).build();
        NativeReceipt expected;
        if (ManagedFormatIntentCodec.inspection(policy)) {
            expected = new NativeInspectionReceipt(operation);
        } else if (policy.action() instanceof ManagedFormatIntentCodec.InitialPolicy
                || policy.action() instanceof ManagedFormatIntentCodec.RefreshPolicy) {
            // Refresh signs the prior global custody as a precondition. The receipt binds the new published root.
            expected = new NativePolicyReceipt(policy.policySha256(), policy.exclusiveNamespaceSha256());
        } else {
            throw invalid("Unknown native policy action");
        }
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
                expected);
    }

    /** Read the administrator's CAS precondition. This read never grants authority to a successor. */
    public String readNativeRenewal(String expectedPolicySha256, Instant deadline, MetaCallDeadline workflow)
            throws IOException {
        var expected = ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(expectedPolicySha256));
        var request = org.pangrova.protocol.meta.v1.ReadNativeOriginObservationRequest.newBuilder()
                .setRoute(route).setExpectedPolicySha256(expected)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, MetaWireCodec.boundedResponse(
                SourceAuthorityServiceGrpc.getReadNativeOriginObservationMethod(),
                org.pangrova.protocol.meta.v1.ReadNativeOriginObservationResponse.parser(), 64 * 1024),
                request, 16 * 1024, workflow);
        if (!response.hasObservation()) throw invalid("Native custody is unavailable for renewal");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt() || !value.hasValidThrough()
                || !expected.equals(value.getExpectedPolicySha256()) || value.getGlobalCustodySha256().size() != 32
                || !value.getReservedObservationSha256().isEmpty() || value.getReservationRevision() != 0
                || !value.getCanonicalInitialQualification().isEmpty()) {
            throw invalid("Wrong native policy or ambiguous custody observation");
        }
        var time = ReadObservationChecks.requireReadCut(route, value.getRoute(), value.getApplied(),
                value.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(time, value.getValidThrough(), deadline,
                "Invalid native renewal deadline"));
        var custody = HexFormat.of().formatHex(value.getGlobalCustodySha256().toByteArray());
        SourceCatalogIntentCodec.digestBytes(custody);
        return custody;
    }

    /** The service only reveals this original plan to its current, independently enrolled observer. */
    public NativeOriginReadPlan readNativeOrigin(ManagedFormatIntentCodec.PolicyInstall original, long revision,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        return readNativeOrigin(original,revision,java.util.OptionalLong.empty(),deadline,workflow);
    }
    public NativeOriginReadPlan readNativeOrigin(ManagedFormatIntentCodec.PolicyInstall original,long revision,
            java.util.OptionalLong previouslyObserved,Instant deadline,MetaCallDeadline workflow)throws IOException{
        if(previouslyObserved.isPresent()&&previouslyObserved.getAsLong()<=revision)throw invalid("Original physical witness must follow the reservation");
        if (!(original.action() instanceof ManagedFormatIntentCodec.ReserveOriginalObservation) || revision <= 0) {
            throw invalid("Expected the original administrator reservation");
        }
        var key = ManagedFormatIntentCodec.inspectionOperation(original);
        var builder = org.pangrova.protocol.meta.v1.ReadNativeOriginObservationRequest.newBuilder().setRoute(route)
                .setReservedObservationSha256(key).setReservationRevision(revision)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        previouslyObserved.ifPresent(builder::setPhysicalWitnessRevision);
        var request=builder.build();
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, MetaWireCodec.boundedResponse(
                SourceAuthorityServiceGrpc.getReadNativeOriginObservationMethod(),
                org.pangrova.protocol.meta.v1.ReadNativeOriginObservationResponse.parser(), 64 * 1024), request,
                16 * 1024, workflow);
        if (!response.hasObservation()) throw invalid("Original native observation unavailable");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt() || !value.hasValidThrough()
                || !value.getGlobalCustodySha256().isEmpty() || !value.getExpectedPolicySha256().isEmpty()
                || !key.equals(value.getReservedObservationSha256()) || value.getReservationRevision() != revision
                || Long.compareUnsigned(value.getApplied().getIndex(), previouslyObserved.orElse(revision)) < 0
                || !ByteString.copyFrom(ManagedFormatIntentCodec.policyBody(original)).equals(value.getCanonicalInitialQualification())) {
            throw invalid("Wrong signed original inspection or source cut");
        }
        var time = ReadObservationChecks.requireReadCut(route, value.getRoute(), value.getApplied(), value.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(time, value.getValidThrough(), deadline, "Invalid native inspection deadline"));
        return NativeOriginReadPlan.fromObserved(original, revision);
    }

    private sealed interface NativeReceipt permits NativeFormatReceipt, NativePolicyReceipt, NativeInspectionReceipt {}

    private record NativeInspectionReceipt(ByteString operation) implements NativeReceipt {}

    private record NativeFormatReceipt(
            ManagedFormatIntentCodec.Format format, int action, boolean effect, boolean freshProvider)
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
            TransferObject writeBindingFrame,
            TransferObject requestFrame,
            List<Partition> partitions,
            Instant absoluteDeadline) {
        private static final int MAX_SELECTOR_BYTES = 128;
        private static final int MAX_SEAL_BYTES = 64 * 1024;

        public OriginalTaskRegistration {
            partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
            requireInputs(executionId, taskId, workerId, taskRequest, admissionSeal, originalWriteBinding,
                    partitions, absoluteDeadline);
            taskRequest = taskRequest.clone();
            admissionSeal = admissionSeal.clone();
            originalWriteBinding = originalWriteBinding.clone();
            authorizationReceiptSha256 = SourceAuthorityChecks.copyDigest(
                    authorizationReceiptSha256, "authorization receipt SHA-256");
            requireFrame(writeBindingFrame, originalWriteBinding);
            requireFrame(requestFrame, taskRequest);
        }

        /** Check selectors, the exact roster and frame sizes before the Coordinator uploads either object. */
        public static void requireInputs(String executionId, String taskId, String workerId,
                byte[] taskRequest, byte[] admissionSeal, byte[] originalWriteBinding,
                List<Partition> partitions, Instant deadline) {
            Partition.requireRoster(partitions);
            AnchorIdentity.requireOrdinaryExecution(executionId);
            AnchorIdentity.requireId(taskId);
            AnchorIdentity.requireId(workerId);
            // RegisterOriginalSourceTask bounds each selector by encoded bytes.
            // Ordinary execution and Worker identity limits alone count Unicode scalars.
            if (executionId.getBytes(StandardCharsets.UTF_8).length > MAX_SELECTOR_BYTES
                    || taskId.getBytes(StandardCharsets.UTF_8).length > MAX_SELECTOR_BYTES
                    || workerId.getBytes(StandardCharsets.UTF_8).length > MAX_SELECTOR_BYTES) {
                throw new IllegalArgumentException("Original source task selector exceeds 128 UTF-8 bytes");
            }
            if (deadline == null || deadline.isBefore(Instant.EPOCH) || deadline.getNano() % NANOS_PER_MILLISECOND != 0
                    || deadline.isAfter(Instant.ofEpochMilli(Long.MAX_VALUE))) {
                throw new IllegalArgumentException("Original source task requires an exact millisecond deadline");
            }
            // The encoded request also carries the route, references and partition roster.
            // Its final size is checked once the exact uploaded revisions are available.
            if (taskRequest == null || taskRequest.length == 0 || taskRequest.length > SourceTaskIntentCodec.MAX_FRAME
                    || originalWriteBinding == null || originalWriteBinding.length == 0
                    || originalWriteBinding.length > SourceTaskIntentCodec.MAX_FRAME
                    || admissionSeal == null || admissionSeal.length == 0 || admissionSeal.length > MAX_SEAL_BYTES
                    || (long) taskRequest.length + originalWriteBinding.length + admissionSeal.length
                            >= MAX_REGISTER_REQUEST) {
                throw new IllegalArgumentException("Original source task registration exceeds its exact frame bounds");
            }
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

    public sealed interface TaskRegistration permits TaskRegistered, Unavailable {}

    public record TaskRegistered(SourceAuthorityMutationReceipt receipt) implements TaskRegistration {
        public TaskRegistered {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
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
        return new OriginalTaskCall(ResolveSourceAuthorityRequest.newBuilder().setRegistration(request).build(),
                registrationOperationId(request), original.absoluteDeadline()).confirm(workflow);
    }

    /** Freeze a released Native report with its verified provider revision on the elected Worker's channel. */
    public OriginalTaskCall originalTerminal(
            String execution, String task, long sequence, byte[] issued, byte[] report, byte[] winner,
            TransferObject winnerFrame, Instant deadline) {
        AnchorIdentity.requireOrdinaryExecution(execution);
        AnchorIdentity.requireId(task);
        if (sequence <= 0 || deadline.getNano() % NANOS_PER_MILLISECOND != 0 || issued.length == 0
                || report.length == 0 || report.length > 64 * 1024 || winner.length == 0
                || winner.length > 4 * 1024 * 1024 || (long) issued.length + report.length + winner.length >= MAX_REGISTER_REQUEST) {
            throw new IllegalArgumentException("Original Worker terminal exceeds its evidence bounds");
        }
        requireFrame(winnerFrame, winner);
        var request = FinishOriginalSourceTaskRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setExecutionId(execution).setTaskId(task)
                .setReportSequence(sequence).setTaskRequest(ByteString.copyFrom(issued)).setTaskReport(ByteString.copyFrom(report))
                .setOriginalWinner(ByteString.copyFrom(winner)).setWinnerFrame(frame(winnerFrame)).build();
        if (request.getSerializedSize() > MAX_REGISTER_REQUEST) throw new IllegalArgumentException("Terminal request bound");
        return new OriginalTaskCall(ResolveSourceAuthorityRequest.newBuilder().setFinish(request).build(),
                originalTaskOperationId(request, TASK_FINISH_DOMAIN), deadline);
    }

    /** The first invocation may mutate. A repeated notification can only read the frozen operation. */
    public final class OriginalTaskCall {
        private final ResolveSourceAuthorityRequest original;
        private final ByteString operation;
        private final Instant deadline;
        private final SourceMutationDispatch dispatch = new SourceMutationDispatch();

        private OriginalTaskCall(ResolveSourceAuthorityRequest original, ByteString operation, Instant deadline) {
            this.original = original;
            this.operation = operation;
            this.deadline = deadline;
        }

        public synchronized TaskRegistration confirm(MetaCallDeadline workflow) {
            workflow.limit(deadline);
            return dispatch.confirm(() -> submit(workflow), () -> lookup(workflow));
        }

        private TaskRegistration submit(MetaCallDeadline workflow) {
            var response = original.hasRegistration()
                    ? MetaUnaryInvoker.submitBeforeLookup(channel, REGISTER_ORIGINAL_TASK,
                            original.getRegistration(), MAX_REGISTER_REQUEST, workflow)
                    : MetaUnaryInvoker.submitBeforeLookup(channel, FINISH_ORIGINAL_TASK,
                            original.getFinish(), MAX_REGISTER_REQUEST, workflow);
            return switch (response.getResultCase()) {
                case RECEIPT -> registered(response.getReceipt());
                case UNAVAILABLE -> unavailable(response.getUnavailable());
                default -> throw invalid("Absent original source task result");
            };
        }

        private TaskRegistered registered(SourceAuthorityMutationReceipt value) {
            return new TaskRegistered(requireTaskReceipt(value, operation, deadline, route,
                    original.hasRegistration() ? 5 : 9));
        }

        private TaskRegistration lookup(MetaCallDeadline workflow) {
            var status = original.toBuilder().setStatusDeadline(MetaWireCodec.encodeInstant(deadline)).build();
            var result = MetaClient.unary(channel, RESOLVE, status, MAX_REGISTER_REQUEST + 32, workflow);
            return switch (result.getResultCase()) {
                case RECEIPT -> registered(result.getReceipt());
                case UNAVAILABLE -> unavailable(result.getUnavailable());
                case MISSING -> {
                    var missing = result.getMissing();
                    if (!missing.getOperationId().equals(operation) || !missing.hasApplied() || !missing.hasObservedAt()) {
                        throw invalid("Wrong source task absence");
                    }
                    SourceAuthorityChecks.digest(missing.getIntentSha256());
                    ReadObservationChecks.requireObservation(route, missing.getApplied(), missing.getObservedAt(), deadline);
                    throw new IllegalStateException("No confirmed original source task receipt");
                }
                default -> throw invalid("Absent original source task status");
            };
        }
    }

    /** The server derives the mutation from its own allocated stage and the actual TLS caller. */
    public void advanceOriginalBlobReadControl(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,ByteString ticket,
            ByteString joined,Instant reportingDeadline,MetaCallDeadline workflow){
        SourceAuthorityChecks.digest(ticket);int phase=joined.isEmpty()?1:2;
        if(phase==2)SourceAuthorityChecks.digest(joined);
        else if(!c.deadline().equals(reportingDeadline))throw invalid("ENTER cannot extend original deadline");
        var q=org.pangrova.protocol.meta.v1.AdvanceOriginalBlobReadControlRequest.newBuilder().setRoute(route)
           .setExecutionId(c.execution()).setControlSha256(ticket).setCommandSha256(c.commandSha256()).setOriginalReadScopeSha256(c.scopeSha256())
           .setOperation(c.operation()).setPhase(phase).setJoinedResultSha256(joined).setAbsoluteDeadline(MetaWireCodec.encodeInstant(reportingDeadline)).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getAdvanceOriginalBlobReadControlMethod(),SourceAuthorityMutationResponse.parser(),8192);
        workflow.limit(reportingDeadline);var result=MetaClient.unary(channel,method,q,8192,workflow);
        // A historical receipt for ENTER is not permission to perform the I/O a second time.
        if(phase==1? !result.hasEntered() || result.getEntered().getKindValue()!=19 || !result.getEntered().hasReceipt() :!result.hasReceipt())
            throw invalid("Original read ENTER/JOIN not confirmed");
        var receipt=phase==1?result.getEntered().getReceipt():result.getReceipt();
        if(!receipt.getOperationId().equals(LanceBlobReaderClient.operation(ticket,phase))||!receipt.hasOriginalDeadline()
            || !receipt.getOriginalDeadline().equals(q.getAbsoluteDeadline()) || !receipt.hasAppliedRevision()
            || Long.compareUnsigned(receipt.getAppliedRevision(),route.getDirectoryRevision())<=0 || !receipt.hasLanceBlobReadControlSha256()
            || !receipt.getLanceBlobReadControlSha256().equals(ticket))throw invalid("Foreign read control receipt");
        SourceAuthorityChecks.digest(receipt.getIntentSha256());
    }
    public void recordOriginalStageResult(String execution, ByteString fingerprint, String invocation, int action,
            Integer ordinal, ByteString nativeResponse, Instant deadline, MetaCallDeadline workflow) {
        AnchorIdentity.requireOrdinaryExecution(execution);
        SourceAuthorityChecks.digest(fingerprint);
        if (invocation.isBlank() || invocation.length() > 128) throw invalid("Original stage invocation");
        int maximum = switch (action) {
            case 2, 6 -> 300 * 1024;
            case 4, 5 -> 4096;
            case 7, 9 -> 1024;
            default -> throw invalid("Not a Worker result");
        };
        if (((action == 4 || action == 5) != (ordinal != null)) || (ordinal != null && (ordinal < 0 || ordinal > 258))
                || nativeResponse.isEmpty() || nativeResponse.size() > maximum) throw invalid("Native evidence bound");
        var builder = RecordOriginalStageResultRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setExecutionId(execution)
                .setCommitFingerprint(fingerprint).setInvocationId(invocation).setAction(action).setNativeResponse(nativeResponse);
        if (ordinal != null) builder.setOrdinal(ordinal);
        var request = builder.build();
        var operation = originalTaskOperationId(request, STAGE_RESULT_DOMAIN);
        workflow.limit(deadline);
        var result = MetaClient.unary(channel, ORIGINAL_STAGE_RESULT, request, 300 * 1024 + 4096, workflow);
        if (!result.hasReceipt()) throw invalid("Original native result not durably recorded");
        var receipt = result.getReceipt();
        var stage = receipt.getStageProgress();
        if (!operation.equals(receipt.getOperationId()) || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(request.getAbsoluteDeadline()) || !receipt.hasAppliedRevision()
                || Long.compareUnsigned(receipt.getAppliedRevision(), route.getDirectoryRevision()) <= 0
                || !receipt.hasStageProgress() || !stage.hasAction() || stage.getAction() != action || !stage.hasPhase()
                || stage.hasOrdinal() != (ordinal != null) || (ordinal != null && stage.getOrdinal() != ordinal)) {
            throw invalid("Mismatched Worker result receipt");
        }
        SourceAuthorityChecks.digest(stage.getStateSha256());
        SourceAuthorityChecks.digest(receipt.getIntentSha256());
    }

    private RegisterOriginalSourceTaskRequest registrationRequest(OriginalTaskRegistration original) {
        var builder = RegisterOriginalSourceTaskRequest.newBuilder()
                .setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(original.absoluteDeadline()))
                .setExecutionId(original.executionId())
                .setTaskId(original.taskId())
                .setWorkerId(original.workerId())
                .setTaskRequest(ByteString.copyFrom(original.taskRequest))
                .setAdmissionSeal(ByteString.copyFrom(original.admissionSeal))
                .setOriginalWriteBinding(ByteString.copyFrom(original.originalWriteBinding))
                .setAuthorizationReceiptSha256(ByteString.copyFrom(original.authorizationReceiptSha256))
                .setWriteBindingFrame(frame(original.writeBindingFrame()))
                .setRequestFrame(frame(original.requestFrame()));
        for (Partition partition : original.partitions()) {
            builder.addPartitions(OriginalTaskPartition.newBuilder()
                    .setStage(partition.stage()).setPartition(partition.partition()));
        }
        return builder.build();
    }

    private static OriginalTaskFrameReference frame(TransferObject value) {
        var revision = value.revision();
        return OriginalTaskFrameReference.newBuilder()
                .setProvider(ImmutableRootRefCodec.provider(revision.provider()))
                .setScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex(revision.scopeSha256())))
                .setObjectKey(revision.objectKey())
                .setVersionId(revision.versionId())
                .setSizeBytes(revision.sizeBytes())
                .setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(value.contentSha256())))
                .build();
    }

    private static void requireFrame(TransferObject value, byte[] bytes) {
        if (value == null || value.revision().sizeBytes() != bytes.length
                || !Sha256Digests.matchesSha256(bytes, value.contentSha256())) {
            throw new IllegalArgumentException("Original task frame reference differs from its exact bytes");
        }
    }

    private static ByteString registrationOperationId(RegisterOriginalSourceTaskRequest request) {
        return originalTaskOperationId(request, TASK_REGISTRATION_OP_DOMAIN);
    }

    private static ByteString originalTaskOperationId(com.google.protobuf.MessageLite request, byte[] domain) {
        var digest = Sha256Digests.sha256();
        digest.update(domain);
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

    private static SourceAuthorityMutationReceipt requireTaskReceipt(SourceAuthorityMutationReceipt receipt,
            ByteString operationId, Instant deadline, ReadRoute route, int expectedAction) {
        if (!receipt.getOperationId().equals(operationId)
                || receipt.getIntentSha256().size() != 32
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(MetaWireCodec.encodeInstant(deadline))
                || !receipt.hasAppliedRevision()
                || Long.compareUnsigned(receipt.getAppliedRevision(), route.getDirectoryRevision()) <= 0
                || !receipt.hasTaskProgress()
                || !receipt.getTaskProgress().hasAction()
                || receipt.getTaskProgress().getAction() != expectedAction) {
            throw invalid("Original source task receipt does not bind its exact registration");
        }
        SourceAuthorityChecks.digest(receipt.getIntentSha256());
        SourceAuthorityChecks.digest(receipt.getTaskProgress().getStateSha256());
        return receipt;
    }

    public sealed interface Mutation permits Known, Entered, Unavailable {}

    public sealed interface Resolution permits Known, Missing, Unavailable {}

    public record Known(SourceAuthorityMutationReceipt receipt) implements Mutation, Resolution {
        public Known {
            receipt = MetaWireCodec.snapshot(receipt, SourceAuthorityMutationReceipt.parser());
        }

        @Override public SourceAuthorityMutationReceipt receipt() { return receipt.toBuilder().build(); }
    }

    /** An absence observation is not an admission to replay uncertain I/O. */
    public record Missing(SourceAuthorityMissing observation) implements Resolution {
        public Missing {
            observation = MetaWireCodec.snapshot(observation, SourceAuthorityMissing.parser());
        }

        @Override public SourceAuthorityMissing observation() { return observation.toBuilder().build(); }
    }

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
            return receipt.toBuilder().build();
        }
    }

    /** One original typed mutation attempt; no transport replay or automatic retry. */
    public Mutation mutate(OriginalCall original, MetaCallDeadline workflow) {
        return mutate(original, workflow, () -> {});
    }

    Mutation mutate(OriginalCall original, MetaCallDeadline workflow, Runnable onDispatch) {
        requireOriginal(original);
        workflow.limit(original.originalDeadline());
        original.dispatch.direct();
        return mutation(original, workflow,
                MetaUnaryInvoker.invoke(channel, MUTATE, original.request, MAX_REQUEST, workflow, onDispatch));
    }

    /**
     * Dispatch once, reserving time in the same workflow to read the exact original receipt.
     * Only a direct reply can enter I/O. A repeat call reads status and cannot issue another grant.
     */
    public Mutation mutateOrResolve(OriginalCall original, MetaCallDeadline workflow) {
        requireOriginal(original);
        workflow.limit(original.originalDeadline());
        return original.dispatch.confirm(
                () -> mutation(original, workflow, MetaUnaryInvoker.submitBeforeLookup(
                        channel, MUTATE, original.request, MAX_REQUEST, workflow)),
                () -> {
                    var resolved = resolve(original, original.originalDeadline(), workflow);
                    if (resolved instanceof Known known) return known;
                    if (resolved instanceof Unavailable unavailable) return unavailable;
                    throw new IllegalStateException("No confirmed original source mutation receipt");
                });
    }

    private static Mutation mutation(OriginalCall original, MetaCallDeadline workflow,
            SourceAuthorityMutationResponse result) {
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
                boolean nativeProviderEntered = original.nativeFormat instanceof NativeFormatReceipt f && f.freshProvider()
                        && result.getEntered().getKind() == SourceAuthorityEntered.Kind.NATIVE_PROVIDER;
                if (!(stageEntered || taskEntered || nativeProviderEntered) || !result.getEntered().hasReceipt()) {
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
        var result = MetaClient.unary(channel, RESOLVE, ResolveSourceAuthorityRequest.newBuilder()
                .setOriginal(original.request).setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(),
                MAX_REQUEST, workflow);
        return switch (result.getResultCase()) {
            case RECEIPT -> new Known(requireReceipt(original, result.getReceipt()));
            case MISSING ->
                new Missing(SourceAuthorityChecks.requireMissing(
                        original.request, statusDeadline, result.getMissing()));
            case UNAVAILABLE -> unavailable(result.getUnavailable());
            default -> throw invalid("Absent original source status");
        };
    }

    private SourceAuthorityMutationRequest.Builder request(EncodedIntent original) {
        return SourceAuthorityChecks.original(
                route, original.operationId(), original.intentSha256(), original.originalDeadline());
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
        } else if (original.preparation instanceof SourcePublicationIntentCodec.SealGenesisObservation) {
            if (!receipt.hasPrepared()) throw invalid("Missing GENESIS independent observer seal");
            SourceAuthorityChecks.digest(receipt.getPrepared().getStageSha256());
            SourceAuthorityChecks.digest(receipt.getPrepared().getAllocationSha256());
            SourceAuthorityChecks.digest(receipt.getPrepared().getCandidateSha256());
        } else if (original.acceptance != null) {
            var value = receipt.getAccepted();
            if (!receipt.hasAccepted()
                    || !value.hasVersion()
                    || !value.hasHeadRevision()
                    || !SourceAuthorityChecks.nextRevision(original.write.baseVersion(), value.getVersion())
                    || !SourceAuthorityChecks.nextRevision(original.write.baseHeadRevision(), value.getHeadRevision())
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
                    || !ManagedIcebergCatalogIntentCodec.matches(
                            original.managedIceberg.action(), value.getAction(), value.getCatalog(),
                            original.managedIceberg.catalog(), value.getNamespace(), value.getTable(),
                            uuidHex(value.getTableUuid()), value.getNamespaceRevision(),
                            value.getHeadRevision(), value.getMetadataLocation())) {
                throw invalid("Wrong exact managed Iceberg catalog receipt");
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
        } else if (original.nativeFormat instanceof NativeInspectionReceipt inspection) {
            if (!receipt.hasNativeOriginObservationSha256() || !inspection.operation().equals(receipt.getNativeOriginObservationSha256())) {
                throw invalid("Wrong native observation receipt; a witness is not an installed policy");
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

    private static Unavailable unavailable(SourceAuthorityUnavailable value) {
        return new Unavailable(SourceAuthorityChecks.requireReason(value));
    }
}
