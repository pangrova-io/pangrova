package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import java.util.List;
import org.pangrova.protocol.catalog.enums.LanceIndexCommandOperation;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence.Lease;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence.Worker;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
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
public final class LanceOfficialIndexCommandProof {
    public static final int MAX_BODY_BYTES = 16 * 1024 * 1024;

    private final LanceIndexCommandOperation operation;
    private final LanceOfficialIndexPrepareRequest original;
    private final Message body;
    private final Lease lease;
    private final Worker worker;

    private LanceOfficialIndexCommandProof(LanceIndexCommandOperation operation,
            LanceOfficialIndexPrepareRequest original,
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
    public static LanceOfficialIndexCommandProof from(RuntimeCommand command, Worker authenticated)
            throws InvalidProtocolBufferException {
        LanceOfficialIndexCommandProof result = switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX -> {
                var prepare = command.getPayload().unpack(LanceOfficialIndexPrepareRequest.class);
                yield new LanceOfficialIndexCommandProof(LanceIndexCommandOperation.PREPARE, prepare, prepare,
                        prepare.getExecutionOwner(), prepare.getControlEpoch(), prepare.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            case RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER -> {
                var member = command.getPayload().unpack(LanceOfficialIndexMemberPutRequest.class);
                var prepare = member.getOriginal();
                yield new LanceOfficialIndexCommandProof(LanceIndexCommandOperation.MEMBER, prepare, member,
                        member.getExecutionOwner(), member.getControlEpoch(), member.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            case RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX -> {
                var observe = command.getPayload().unpack(LanceOfficialIndexObserveRequest.class);
                yield new LanceOfficialIndexCommandProof(LanceIndexCommandOperation.OBSERVE,
                        observe.getOriginal(), observe,
                        observe.getExecutionOwner(), observe.getControlEpoch(), observe.getDeadlineEpochMs(),
                        observe.getObserverWorkerId(), observe.getObserverWorker());
            }
            case RUNTIME_COMMAND_TYPE_RETIRE_LANCE_OFFICIAL_INDEX -> {
                var retire = command.getPayload().unpack(LanceOfficialIndexRetireRequest.class);
                var prepare = retire.getObservation().getOriginal();
                yield new LanceOfficialIndexCommandProof(LanceIndexCommandOperation.RETIRE, prepare, retire,
                        retire.getExecutionOwner(), retire.getControlEpoch(), retire.getDeadlineEpochMs(),
                        prepare.getTargetWorkerId(), prepare.getTargetWorker());
            }
            default -> throw new IllegalArgumentException("Expected original official index command");
        };
        var canonical = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(command.getCommandType()).setPayload(Any.pack(result.body)).build();
        if (!command.equals(canonical) || !result.worker.equals(authenticated)) {
            throw new SecurityException("Original official index command requires its registered Worker");
        }
        return result;
    }

    /** Independently retained original INDEX members, not the newly written index outputs. */
    public boolean retainsIndex() {
        return original.getExactReceipts().getObjectsList().stream()
                .anyMatch(receipt -> receipt.getRelativePath().startsWith("_indices/"));
    }

    /** The original durable producer, distinct from the authenticated observer when observing. */
    public Worker producer() {
        return new Worker(original.getTargetWorkerId(), original.getTargetWorker().getAdmissionDomainId(),
                original.getTargetWorker().getIncarnationId());
    }

    public LanceIndexCommandOperation operation() { return operation; }
    public Lease lease() { return lease; }
    public Worker worker() { return worker; }
    public String executionId() { return original.getExecutionId(); }
    public String fingerprint() { return original.getProposalFingerprint(); }
    public String principal() { return original.getSecurity().getPrincipal(); }
    public LanceOfficialIndexSpec spec() { return original.getSpec(); }

    public LanceOfficialIndexProposal proposal(SourceSnapshot source, SourceTableState target,
            AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> members, int fieldId,
            String fieldName, String indexName) {
        return new LanceOfficialIndexProposal(executionId(), principal(), source, target, closure, members,
                fieldId, fieldName, indexName, spec(), budget());
    }
    public AcceptedSourceSnapshot source() {
        return SourceSnapshotCodec.decode(original.getAcceptedSource(), original.getCatalog());
    }
    public LanceOfficialIndexProposal.Budget budget() {
        return new LanceOfficialIndexProposal.Budget(original.getSourceReadBudgetBytes(),
                original.getIndexWriteBudgetBytes(), original.getMaximumIndexMembers(),
                original.getMetadataBudgetBytes());
    }

    public void requireOriginal(LanceOfficialIndexAuthority.Issued issued) {
        if (!Arrays.equals(issued.request().bytes(), original.toByteArray())) {
            throw new IllegalStateException("Official index command differs from the original durable request");
        }
    }

    public UUID slot() {
        return UUID.fromString(((LanceOfficialIndexMemberPutRequest) body).getReservationId());
    }

    public int ordinal() { return ((LanceOfficialIndexMemberPutRequest) body).getOrdinal(); }

    public boolean reopensAcknowledgement() {
        return ((LanceOfficialIndexMemberPutRequest) body).hasAcknowledgedRevision();
    }

    /** Compare the command against the original closed prepared SDK member and durable provider version. */
    public void requireMember(LanceOfficialIndexEvidence.Prepared prepared,
            Optional<ExactObjectRevision> originalAcknowledgement) {
        var expected = LanceOfficialIndexEvidence.memberPut(prepared, slot(), ordinal(), lease,
                originalAcknowledgement);
        if (!body.equals(expected)) {
            throw new IllegalStateException("Official index member differs from its original closed slot");
        }
    }

    public void requireObservation(LanceOfficialIndexAuthority.ObservationIssued observation) {
        if (!body.equals(observation.request().wire())) {
            throw new IllegalStateException("Official index command differs from its original observation");
        }
    }

    /** Compare retirement with the original already joined observation, without deleting any object. */
    public void requireRetirement(LanceOfficialIndexAuthority.ObservationIssued observation) {
        var expected = LanceOfficialIndexEvidence.retire(observation.joined().orElseThrow(), lease);
        if (!body.equals(expected)) {
            throw new IllegalStateException("Official index retirement differs from the original joined observation");
        }
    }
}
