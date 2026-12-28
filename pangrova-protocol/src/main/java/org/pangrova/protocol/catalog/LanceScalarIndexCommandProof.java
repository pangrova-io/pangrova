package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.protocol.catalog.enums.LanceIndexCommandOperation;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Lease;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Worker;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexObserveRequest;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceScalarIndexRetireRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

/**
 * A read-only projection on the original command carried by the registered Worker transport.
 * Parsing a command creates no authority; the persistent original owner must confirm all facts.
 */
@Internal
public final class LanceScalarIndexCommandProof {
    public static final int MAX_BODY_BYTES = 16 * 1024 * 1024;

    private final LanceIndexCommandOperation operation;
    private final LanceScalarIndexPrepareRequest original;
    private final Message body;
    private final Lease lease;
    private final Worker worker;

    private LanceScalarIndexCommandProof(LanceIndexCommandOperation operation, LanceScalarIndexPrepareRequest original,
            Message body, ExecutionOwnerIdentity owner, long epoch, long deadline,
            String workerId, WorkerExecutionIdentity identity) {
        this.operation = operation;
        this.original = original;
        this.body = body;
        this.lease = new Lease(owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken(),
                epoch, deadline);
        this.worker = new Worker(workerId, identity.getAdmissionDomainId(), identity.getIncarnationId());
    }

    /** Parse only the original canonical private commands for this actual registered process. */
    public static LanceScalarIndexCommandProof from(RuntimeCommand command, Worker authenticated)
            throws InvalidProtocolBufferException {
        LanceScalarIndexCommandProof result = switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX -> {
                var prepare = command.getPayload().unpack(LanceScalarIndexPrepareRequest.class);
                yield new LanceScalarIndexCommandProof(LanceIndexCommandOperation.PREPARE, prepare, prepare,
                        prepare.getExecutionOwner(), prepare.getControlEpoch(), prepare.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            case RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER -> {
                var member = command.getPayload().unpack(LanceScalarIndexMemberPutRequest.class);
                var prepare = member.getOriginal();
                yield new LanceScalarIndexCommandProof(LanceIndexCommandOperation.MEMBER, prepare, member,
                        member.getExecutionOwner(), member.getControlEpoch(), member.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            case RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX -> {
                var observe = command.getPayload().unpack(LanceScalarIndexObserveRequest.class);
                yield new LanceScalarIndexCommandProof(LanceIndexCommandOperation.OBSERVE,
                        observe.getOriginal(), observe,
                        observe.getExecutionOwner(), observe.getControlEpoch(), observe.getDeadlineEpochMs(),
                        observe.getObserverWorkerId(), observe.getObserverWorker());
            }
            case RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX -> {
                var retire = command.getPayload().unpack(LanceScalarIndexRetireRequest.class);
                var prepare = retire.getObservation().getOriginal();
                yield new LanceScalarIndexCommandProof(LanceIndexCommandOperation.RETIRE, prepare, retire,
                        retire.getExecutionOwner(), retire.getControlEpoch(), retire.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            default -> throw new IllegalArgumentException("Expected original scalar index command");
        };
        var canonical = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(command.getCommandType()).setPayload(Any.pack(result.body)).build();
        if (!command.equals(canonical) || !result.worker.equals(authenticated)) {
            throw new SecurityException("Original scalar index command requires its registered Worker");
        }
        return result;
    }

    public record Schema(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request,
            AcceptedSourceSnapshot source, Lease lease, Worker worker) {
        public Schema {
            NativeRetainedManifestScan.requireQualifiedOssSelectedMode(request);
            var owner = request.getOriginalOssSelectedOwner();
            var expectedLease = new Lease(owner.getExecutionOwner().getOwnerId(),
                    owner.getExecutionOwner().getOwnerIncarnation(), owner.getExecutionOwner().getFencingToken(),
                    owner.getControlEpoch(), request.getDeadlineEpochMs());
            var expectedWorker = new Worker(owner.getWorkerId(), owner.getWorker().getAdmissionDomainId(),
                    owner.getWorker().getIncarnationId());
            if (!request.getIncludeOriginalFields() || request.hasDeleteSelection()
                    || request.getOriginalSchemaAuthorizationScope().isEmpty()
                    || !SourceSnapshotCodec.encode(source, request.getCatalog()).equals(request.getAcceptedSnapshot())
                    || !expectedLease.equals(lease) || !expectedWorker.equals(worker)) {
                throw new IllegalArgumentException("Expected original manifest-only scalar schema observation");
            }
        }

        public String executionId() { return request.getOriginalOssSelectedOwner().getExecutionId(); }
        public String principal() { return request.getSecurity().getPrincipal(); }
        public byte[] authorizationScope() { return request.getOriginalSchemaAuthorizationScope().toByteArray(); }

        /** Only the original durable closure can confirm a manifest observation. */
        public void requireClosure(AcceptedSourceClosure closure) {
            closure.requireLegacy();
            if (!org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(source).equals(closure.publication())
                    || !request.getRetainedManifest().equals(
                            NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), closure.manifest()))) {
                throw new IllegalStateException("Scalar schema manifest receipt changed");
            }
        }
    }

    /** A registered Worker may request original field identities, not an index or data read grant. */
    public static Schema schema(RuntimeCommand command, Worker authenticated) throws InvalidProtocolBufferException {
        if (command.getCommandType() != org.pangrova.protocol.v2.RuntimeCommandType
                .RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS) {
            throw new IllegalArgumentException("Expected scalar schema observation");
        }
        var request = command.getPayload().unpack(org.pangrova.protocol.v2.DatasetScanPartitionsRequest.class);
        var source = NativeRetainedManifestScan.requireQualifiedOssSelectedMode(request);
        var owner = request.getOriginalOssSelectedOwner();
        var lease = new Lease(owner.getExecutionOwner().getOwnerId(), owner.getExecutionOwner().getOwnerIncarnation(),
                owner.getExecutionOwner().getFencingToken(), owner.getControlEpoch(), request.getDeadlineEpochMs());
        var result = new Schema(request, source, lease, authenticated);
        if (!command.equals(RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(command.getCommandType()).setPayload(Any.pack(request)).build())) {
            throw new IllegalArgumentException("Noncanonical scalar schema observation");
        }
        return result;
    }

    public LanceIndexCommandOperation operation() { return operation; }
    public Lease lease() { return lease; }
    public Worker worker() { return worker; }
    public SourceScalarIndexKind kind() { return LanceScalarIndexEvidence.sourceKind(original.getKind()); }
    public int segmentCount() {
        return original.getSdkFragmentsCount() > 0 ? original.getSdkFragmentsCount()
                : original.getSecondSegmentUuid().isEmpty() ? 1 : 2;
    }
    /** The original claimed fragment scope; durable reconstruction still checks the entire issued wire. */
    public java.util.List<LanceSdkScalarIndexRoster.Fragment> sdkFragments() {
        return original.getSdkFragmentsCount() == 0 ? java.util.List.of()
                : LanceSdkScalarIndexRosterWire.requireOriginalScope(original);
    }
    public String executionId() { return original.getExecutionId(); }
    public String fingerprint() { return original.getProposalFingerprint(); }
    public String principal() { return original.getSecurity().getPrincipal(); }
    public AcceptedSourceSnapshot source() {
        return SourceSnapshotCodec.decode(original.getAcceptedSource(), original.getCatalog());
    }
    public LanceScalarIndexProposal.Budget budget() {
        return new LanceScalarIndexProposal.Budget(original.getSourceReadBudgetBytes(),
                original.getIndexWriteBudgetBytes(), original.getMaximumIndexMembers(),
                original.getMetadataBudgetBytes());
    }

    public void requireOriginal(LanceScalarIndexAuthority.Issued issued) {
        if (!Arrays.equals(issued.request().bytes(), original.toByteArray())) {
            throw new IllegalStateException("Scalar index command differs from the original durable request");
        }
    }

    public UUID slot() {
        return UUID.fromString(((LanceScalarIndexMemberPutRequest) body).getReservationId());
    }

    public int ordinal() { return ((LanceScalarIndexMemberPutRequest) body).getOrdinal(); }

    public boolean reopensAcknowledgement() {
        return ((LanceScalarIndexMemberPutRequest) body).hasAcknowledgedRevision();
    }

    /** Compare the command against the original closed prepared SDK member and durable provider version. */
    public void requireMember(LanceScalarIndexEvidence.Prepared prepared,
            Optional<ExactObjectRevision> originalAcknowledgement) {
        var expected = LanceScalarIndexEvidence.memberPut(prepared, slot(), ordinal(), lease,
                originalAcknowledgement);
        if (!body.equals(expected)) {
            throw new IllegalStateException("Scalar index member differs from its original closed slot");
        }
    }

    public void requireObservation(LanceScalarIndexAuthority.ObservationIssued observation) {
        if (!body.equals(observation.request().wire())) {
            throw new IllegalStateException("Scalar index command differs from its original observation");
        }
    }

    /** Compare retirement with the original already joined observation, without deleting any object. */
    public void requireRetirement(LanceScalarIndexAuthority.ObservationIssued observation) {
        var expected = LanceScalarIndexEvidence.retire(observation.joined().orElseThrow(), lease);
        if (!body.equals(expected)) {
            throw new IllegalStateException("Scalar index retirement differs from the original joined observation");
        }
    }
}
