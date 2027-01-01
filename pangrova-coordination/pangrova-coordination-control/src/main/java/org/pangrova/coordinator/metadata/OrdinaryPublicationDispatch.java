package org.pangrova.coordinator.metadata;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStagePreparation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WritePreparationOutcome;

import java.net.URI;
import java.util.Optional;
import java.util.UUID;

/** One original elected Worker prepares the transaction and manifest. Its HTTP marker grants no publish rights. */
public final class OrdinaryPublicationDispatch {
    private final PrepareDistributedWriteRequest request;
    private final SourcePrepareInvocation invocation;

    private OrdinaryPublicationDispatch(PrepareDistributedWriteRequest request, URI endpoint) {
        this.request = request;
        var original = LanceOrdinaryPreparationRequest.from(request);
        this.invocation = new SourcePrepareInvocation(original.executionId(), original.fingerprint(),
                original.invocationId(), 0, "", endpoint.toString(), original.digest());
    }

    /** Bind the managed INSERT to its elected task, retained intent and original execution fence. */
    public static OrdinaryPublicationDispatch elected(WorkerInfo worker, SecurityContext security, WriteCommitEntry intent,
            ExecutionAnchor owner, long deadline, long controlEpoch, SourcePublicationReservation reservation) {
        return elected(worker, security, intent, owner, deadline, controlEpoch, reservation, Optional.empty());
    }

    /** The typed Stage projection is part of the original Native request digest, before any network dispatch. */
    public static OrdinaryPublicationDispatch elected(WorkerInfo worker, SecurityContext security, WriteCommitEntry intent,
            ExecutionAnchor owner, long deadline, long controlEpoch, SourcePublicationReservation reservation,
            Optional<FrozenStagePreparation> frozenStage) {
        var draft = target(WorkerNativeDatasetControl.prepareRequest(security, intent, owner, deadline,
                controlEpoch, reservation), worker).setInvocationId(UUID.randomUUID().toString().replace("-", ""));
        frozenStage.ifPresent(stage -> {
            if (!stage.workerId().equals(worker.workerId()) || !stage.worker().equals(worker.workerExecutionIdentity())
                    || !stage.matchesInventory(worker.capabilityInventory()) || reservation.base().version() == 0) {
                throw new SecurityException("Stage projection must target its original qualified append Worker");
            }
            draft.setFrozenStageProjection(stage.projection());
        });
        var request = draft.build();
        var binding = request.getOutputBinding().getLance();
        boolean creation = reservation.base().version() == 0;
        boolean operation = switch (binding.getOperation()) {
            case LANCE_WRITE_OPERATION_CREATE -> creation;
            case LANCE_WRITE_OPERATION_APPEND -> !creation;
            default -> false;
        };
        if (!operation || creation == reservation.baseSnapshot().isPresent() || !binding.hasOrdinaryFile()
                || binding.getOrdinaryFile().hasBaseManifest() == creation
                || request.getFragmentsList().stream().noneMatch(fragment -> fragment.getTaskAttempt()
                        .getWorkerExecutionIdentity().equals(request.getOrdinaryTargetWorker()))) {
            throw new SecurityException("Missing original Lance preparation winner");
        }
        var original = LanceOrdinaryPreparationRequest.from(request);
        original.requireFrozenStage(frozenStage);
        original.requireOriginal(reservation, new LanceOrdinaryPreparationRequest.Intent(intent.queryId(),
                intent.commitFingerprint(), intent.tenantId(), intent.principal(), intent.writeOutputBinding(),
                intent.state() == WriteCommitState.PENDING && intent.publication() == null, intent.ownerId(),
                intent.ownerIncarnation(), intent.executionFencingToken(), intent.fragments()), owner);
        return new OrdinaryPublicationDispatch(request, WorkerNativeDatasetControl.workerEndpoint(worker));
    }

    static PrepareDistributedWriteRequest.Builder target(PrepareDistributedWriteRequest request, WorkerInfo worker) {
        return request.toBuilder().setObjectPageIndex(0).setAfterObjectPath("")
                .setObjectPageSize(SourceObjectPage.MAX_PAGE_OBJECTS)
                .setOrdinaryTargetWorker(worker.workerExecutionIdentity().toProto())
                .setOrdinaryTargetWorkerId(worker.workerId());
    }

    // Immutable, package-only view; no invocation creation or change of target.
    PrepareDistributedWriteRequest issuedRequest() { return request; }

    public SourcePrepareInvocation invocation() { return invocation; }

    /** Send only after durable issuance of this exact request. The Worker returns a receipt-only marker. */
    public void send(NativeDatasetControlClient client) {
        send(client, URI.create(invocation.workerEndpoint()), request, invocation);
    }

    static void send(NativeDatasetControlClient client, URI endpoint, PrepareDistributedWriteRequest original,
            SourcePrepareInvocation invocation) {
        var response = client.call(endpoint, WorkerNativeDatasetControl.command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE,
                original.toBuilder().setInvocationId(invocation.invocationId()).build()), original.getDeadlineEpochMs());
        requireMarker(response, original.getCommitFingerprint(), invocation.invocationId());
    }

    /** Validate a returned marker without granting publication or sending a second SDK command. */
    @org.pangrova.common.api.annotation.Internal
    public static void requireMarker(org.pangrova.protocol.v2.RuntimeCommandResponse response,
            String originalFingerprint, String originalInvocation) {
        if (!response.getSuccess() || response.hasError()) {
            throw new IllegalArgumentException("Ordinary worker did not return a successful marker");
        }
        try {
            var marker = response.getPayload().unpack(PrepareDistributedWriteResult.class);
            if (!marker.getSdkJoined() || !marker.getCommitFingerprint().equals(originalFingerprint)
                    || !marker.getInvocationId().equals(originalInvocation)
                    || marker.getOutcome() != WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED
                    || marker.hasPublication() || marker.hasObjectPage() || !marker.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Ordinary worker marker differs from its original preparation");
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Ordinary worker marker is malformed", malformed);
        }
    }
}
