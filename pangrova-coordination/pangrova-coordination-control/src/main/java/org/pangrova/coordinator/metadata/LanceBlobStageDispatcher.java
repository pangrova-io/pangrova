package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.coordinator.exception.NativeDatasetControlRpcException;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobStageRetirement;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.URI;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Supplier;

/** Private V269 dispatch. An uncertain SDK invocation is observed on its original Worker, never reissued. */
final class LanceBlobStageDispatcher {
    private final LanceBlobStageAuthority authority;
    private final NativeDatasetControlClient client;

    LanceBlobStageDispatcher(LanceBlobStageAuthority authority, NativeDatasetControlClient client) {
        this.authority = authority;
        this.client = client;
    }

    record Execution(CatalogExecutionBinding catalog, SecurityContext security, ExecutionOwnerIdentity owner,
            long controlEpoch, long deadline) {}

    record Prepared(LanceBlobStageAuthority.StageGrant grant, LanceBlobStageEvidence evidence) {}

    Optional<Prepared> prepare(SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Execution execution, Supplier<URI> selectWorker, Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob stage differs from its original publication tenant");
        }
        var existing = authority.reopenBlobStage(reservation);
        var original = authority.originalBlobInputRequest(reservation,
                existing.map(LanceBlobStageAuthority.StageGrant::expected).orElse(expected));
        byte[] digest = ProtocolChecksums.sha256(original.toByteArray()).getDigest().toByteArray();
        var issued = existing.orElseGet(() -> authority.issueBlobStage(reservation, expected,
                selectWorker.get().toString(), digest));
        var invocation = issued.invocation();
        if (!invocation.executionId().equals(reservation.executionId())
                || !invocation.fingerprint().equals(reservation.fingerprint())
                || !MessageDigest.isEqual(digest, invocation.requestSha256())) {
            throw new IllegalStateException("Original V269 stage issuance is not the retained elected input");
        }
        // Reopened durable observation is sufficient to recover exact member
        // reservations, not live SDK availability or provider acknowledgement.
        var durable = authority.reopenBlobInventory(reservation);
        if (durable.isPresent()) return durable.map(evidence -> new Prepared(issued, evidence));
        var request = request(reservation, issued, execution);
        var type = issued.firstDispatch() ? RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE
                : RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE;
        if (issued.firstDispatch()) request.setInput(original);
        var frozen = request.build();
        LanceBlobStageControlCodec.requireRequest(type, frozen);
        requireCurrent.run();
        try {
            var result = call(issued, type, frozen, execution.deadline());
            if (result.getState() != LanceBlobStageControlResult.State.PRESENT) return Optional.empty();
            requireCurrent.run();
            var evidence = authority.observeBlobStage(reservation, invocation, result.getInventory().toByteArray());
            return Optional.of(new Prepared(issued, evidence));
        } catch (NativeDatasetControlRpcException uncertain) {
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob stage response is unconfirmed", malformed);
        }
    }

    record Retirement(byte[] receipt, boolean workerAcknowledged) {
        Retirement { receipt = receipt.clone(); }
        @Override public byte[] receipt() { return receipt.clone(); }
    }

    /** The complete verified cohort precedes local retirement; the exact result precedes receipt ACK. */
    Optional<Retirement> retire(SourcePublicationReservation reservation, Execution execution,
            Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob retirement differs from its original publication tenant");
        }
        var issued = authority.reopenBlobStage(reservation).orElseThrow();
        authority.verifiedBlobStage(reservation);
        var original = authority.reopenBlobRetirement(reservation);
        byte[] proof;
        try {
            if (original.isPresent()) {
                proof = original.orElseThrow();
            } else {
                var request = request(reservation, issued, execution).build();
                requireCurrent.run();
                var result = call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                        request, execution.deadline());
                if (result.getState() != LanceBlobStageControlResult.State.RETIRED) return Optional.empty();
                requireCurrent.run();
                proof = authority.retireBlobStage(reservation, issued.invocation(), result.toByteArray());
            }
            LanceBlobStageRetirement.verify(issued.invocation(), proof);
        } catch (NativeDatasetControlRpcException uncertain) {
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob retirement response is unconfirmed", malformed);
        }
        // Local resource ownership has retired and the actual response is now
        // durable. Failure acknowledging the replay-cache only leaves its slot.
        var request = request(reservation, issued, execution)
                .setRetirementResponseSha256(ProtocolChecksums.sha256(proof).getDigest()).build();
        try {
            requireCurrent.run();
            call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                    request, execution.deadline());
            return Optional.of(new Retirement(proof, true));
        } catch (NativeDatasetControlRpcException | InvalidProtocolBufferException uncertain) {
            return Optional.of(new Retirement(proof, false));
        }
    }

    private LanceBlobStageControlResult call(LanceBlobStageAuthority.StageGrant issued, RuntimeCommandType type,
            LanceBlobStageControlRequest request, long deadline) throws InvalidProtocolBufferException {
        LanceBlobStageControlCodec.requireRequest(type, request);
        var response = client.call(URI.create(issued.invocation().workerEndpoint()), RuntimeCommand.newBuilder()
                .setProtocol(CanonicalProtocolIdentity.current()).setCommandType(type).setPayload(Any.pack(request))
                .build(), deadline);
        return LanceBlobStageControlCodec.requireResult(type, request,
                response.getPayload().unpack(LanceBlobStageControlResult.class));
    }

    private static LanceBlobStageControlRequest.Builder request(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, Execution execution) {
        return LanceBlobStageControlRequest.newBuilder().setCatalog(execution.catalog())
                .setSecurity(execution.security()).setExecutionId(reservation.executionId())
                .setExecutionOwner(execution.owner()).setControlEpoch(execution.controlEpoch())
                .setDeadlineEpochMs(execution.deadline()).setInvocationId(issued.invocation().invocationId())
                .setRequestSha256(ByteString.copyFrom(issued.invocation().requestSha256()))
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())));
    }

}
