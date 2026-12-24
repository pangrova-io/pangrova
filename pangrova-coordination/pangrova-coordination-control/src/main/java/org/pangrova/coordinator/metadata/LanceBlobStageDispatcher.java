package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import java.util.function.Supplier;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.coordinator.exception.NativeDatasetControlRpcException;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobRetirementProgress;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobStageControlCodec;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.catalog.LanceBlobStageRetirement;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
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
import java.util.function.LongFunction;
import java.util.function.Function;
import org.pangrova.protocol.catalog.enums.LanceBlobRetirementState;

/** Private V269 dispatch. An uncertain SDK invocation is observed on its original Worker, never reissued. */
final class LanceBlobStageDispatcher {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(LanceBlobStageDispatcher.class);
    private final LanceBlobStageAuthority authority;
    private final NativeDatasetControlClient client;

    LanceBlobStageDispatcher(LanceBlobStageAuthority authority, NativeDatasetControlClient client) {
        this.authority = authority;
        this.client = client;
    }

    record Execution(CatalogExecutionBinding catalog, SecurityContext security, ExecutionOwnerIdentity owner,
            long controlEpoch, long deadline) {}

    record Prepared(LanceBlobStageAuthority.StageGrant grant, LanceBlobStageEvidence evidence) {}

    record ObserverTarget(URI endpoint, org.pangrova.protocol.v2.WorkerExecutionIdentity identity) {
        ObserverTarget {
            java.util.Objects.requireNonNull(endpoint);
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(identity);
        }
    }

    /** Continue one durable private write from its original elected task cohort, not a fresh producer. */
    Optional<LanceBlobCandidateObserveResult> complete(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Execution execution, LongFunction<URI> worker,
            Function<URI, ObserverTarget> observer,
            Runnable requireCurrent) {
        requireCurrent.run();
        var existing = authority.reopenBlobCandidate(reservation);
        if (existing.isPresent()) {
            // Candidate visibility does not depend on the original live Worker. A normal
            // replay nevertheless offers its exact retirement ACK again to recover a missed response.
            reconcileRetirement(reservation, execution, requireCurrent);
            return existing.map(LanceBlobStageAuthority.ObservedCandidate::observation);
        }
        if (prepare(reservation, expected, execution, worker, requireCurrent).isEmpty()
                || transferMembers(reservation, execution, producer -> observer.apply(producer).endpoint(),
                        requireCurrent).isEmpty()
                || retire(reservation, execution, requireCurrent).isEmpty()) {
            return Optional.empty();
        }
        return observeCandidate(reservation, execution, observer, requireCurrent);
    }

    /** Prepare source publication only after the original independent Native observation is durable. */
    Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> completePublication(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Execution execution, LongFunction<URI> worker, Function<URI, ObserverTarget> observer,
            Runnable requireCurrent) {
        if (complete(reservation, expected, execution, worker, observer, requireCurrent).isEmpty()) {
            return Optional.empty();
        }
        requireCurrent.run();
        return Optional.of(authority.prepareBlobPublication(reservation));
    }

    /** Controlled caller only: original typed extent stage, durable independent observer,
     * then existing prepared owner. */
    Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> completeExtentPublication(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Execution execution, LongFunction<URI> worker, Function<URI, ObserverTarget> observer,
            Runnable requireCurrent) {
        return completeExtentPublication(reservation, expected, execution, worker, observer, requireCurrent,
                Optional::empty);
    }

    Optional<org.pangrova.connector.api.metadata.PreparedSourcePublication> completeExtentPublication(
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Execution execution, LongFunction<URI> worker, Function<URI, ObserverTarget> observer,
            Runnable requireCurrent, Supplier<Optional<LanceBlobExtentSuccessorWitness>> witness) {
        requireExtentTenant(reservation, execution, requireCurrent);
        if (authority.reopenExtentBlobCandidate(reservation).isEmpty()) {
            var stage = authority.reopenExtentBlobStage(reservation);
            boolean retired = stage.isPresent() && authority.reopenExtentBlobRetirement(reservation).isPresent();
            if (!retired && (prepareExtent(reservation, expected, execution, worker, requireCurrent, witness).isEmpty()
                    || transferExtentMembers(reservation, execution, producer -> observer.apply(producer).endpoint(),
                            requireCurrent).isEmpty())) {
                return Optional.empty();
            }
            if ((!retired && retireExtent(reservation, execution, requireCurrent).isEmpty())
                    || observeExtentCandidate(reservation, execution, observer, requireCurrent, witness).isEmpty()) {
                return Optional.empty();
            }
        }
        requireCurrent.run();
        return Optional.of(authority.prepareExtentBlobPublication(reservation));
    }

    Optional<Prepared> prepare(SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected expected,
            Execution execution, LongFunction<URI> selectWorker, Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob stage differs from its original publication tenant");
        }
        var existing = authority.reopenBlobStage(reservation);
        var original = authority.originalBlobInputRequest(reservation,
                existing.map(LanceBlobStageAuthority.StageGrant::expected).orElse(expected));
        byte[] digest = original.sha256();
        var issued = existing.orElseGet(() -> authority.issueBlobStage(reservation, expected,
                selectWorker.apply(original.wireRequest().getInputObjectBytes()).toString(), digest));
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
        if (issued.firstDispatch()) request.setInput(original.wireRequest());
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
            LOG.warn("event=blob_stage_unconfirmed phase=prepare queryId={} fingerprint={}",
                    reservation.executionId(), reservation.fingerprint(), uncertain);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob stage response is unconfirmed", malformed);
        }
    }

    /**
     * Explicit signed CREATE or retained APPEND. The original independent typed observer
     * and acceptance authority must still join before any publication becomes visible.
     */
    Optional<ExtentPrepared> prepareExtent(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Execution execution, LongFunction<URI> selectWorker,
            Runnable requireCurrent) {
        return prepareExtent(reservation, expected, execution, selectWorker, requireCurrent, Optional::empty);
    }

    private Optional<ExtentPrepared> prepareExtent(SourcePublicationReservation reservation,
            LanceBlobStageEvidence.Expected expected, Execution execution, LongFunction<URI> selectWorker,
            Runnable requireCurrent, Supplier<Optional<LanceBlobExtentSuccessorWitness>> witness) {
        requireExtentTenant(reservation, execution, requireCurrent);
        var existing = authority.reopenExtentBlobStage(reservation);
        var admitted = authority.originalExtentBlobInputRequest(reservation,
                existing.map(LanceBlobStageAuthority.StageGrant::expected).orElse(expected));
        requireExactExtentOrigin(reservation, execution, admitted.origin());
        var original = admitted.request();
        byte[] digest = original.sha256();
        var parentWitness = existing.isEmpty() ? witness.get() : Optional.<LanceBlobExtentSuccessorWitness>empty();
        var issued = existing.orElseGet(() -> authority.issueExtentBlobStage(reservation, expected,
                selectWorker.apply(original.wireRequest().getInputObjectBytes()).toString(), digest));
        var invocation = issued.invocation();
        if (!invocation.executionId().equals(reservation.executionId())
                || !invocation.fingerprint().equals(reservation.fingerprint())
                || !MessageDigest.isEqual(digest, invocation.requestSha256())) {
            throw new IllegalStateException("Original extent stage issuance differs from elected input");
        }
        var durable = authority.reopenExtentBlobInventory(reservation);
        if (durable.isPresent()) return durable.map(inventory -> new ExtentPrepared(issued, inventory.wire()));
        var request = extentRequest(reservation, issued, execution);
        var type = issued.firstDispatch() ? RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE
                : RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE;
        if (issued.firstDispatch()) {
            request.setInput(original.wireRequest());
            parentWitness.ifPresent(request::setExtentSuccessorWitness);
        }
        requireCurrent.run();
        try {
            var result = call(issued, type, request.build(), execution.deadline());
            if (result.getState() != LanceBlobStageControlResult.State.PRESENT) return Optional.empty();
            requireCurrent.run();
            var initial = authority.observeExtentBlobInitial(reservation, invocation,
                    result.getInventory().toByteArray());
            return Optional.of(new ExtentPrepared(issued, initial.inventory()));
        } catch (NativeDatasetControlRpcException uncertain) {
            deferredExtent(reservation, "extent-prepare", uncertain);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original extent initial response is unconfirmed", malformed);
        }
    }

    record ExtentPrepared(LanceBlobStageAuthority.StageGrant grant, LanceBlobStageInventory inventory) {}

    /**
     * Join every verified original prefix receipt, then one local-only extent finalization on the
     * same original stage. Actual pack PUT and ACK use the existing member state machine, never a new owner.
     */
    Optional<LanceBlobStageInventory> transferExtentMembers(SourcePublicationReservation reservation,
            Execution execution, Function<URI, URI> verifyWorker, Runnable requireCurrent) {
        requireExtentTenant(reservation, execution, requireCurrent);
        var issued = authority.reopenExtentBlobStage(reservation).orElseThrow();
        var wire = authority.reopenExtentBlobInventory(reservation).orElseThrow().wire();
        try {
            // A persisted terminal already proves the complete original prefix; do not reopen or PUT it again.
            if (!wire.hasProducerExtentRoot()) {
                for (int ordinal = 0; ordinal < wire.getMembersCount(); ordinal++) {
                    if (!transferExtentMember(reservation, issued, execution, wire, ordinal,
                            verifyWorker, requireCurrent)) {
                        return Optional.empty();
                    }
                }
            }
            var prefix = authority.verifiedExtentBlobPrefix(reservation, issued.invocation());
            var terminal = prefix.terminal().map(LanceBlobExtentStageSeal.Inventory::wire);
            if (terminal.isEmpty()) {
                terminal = finalizeExtent(reservation, issued, execution, prefix, requireCurrent);
            }
            if (terminal.isEmpty()) return Optional.empty();
            var finalWire = terminal.orElseThrow();
            int packOrdinal = finalWire.getMembersCount() - 1;
            if (!transferExtentMember(reservation, issued, execution, finalWire, packOrdinal,
                    verifyWorker, requireCurrent)) {
                return Optional.empty();
            }
            // Re-open the terminal proof and last durable exact ACK after the independently verified PUT.
            requireCurrent.run();
            var verified = authority.verifiedExtentBlobPrefix(reservation, issued.invocation())
                    .terminal().orElseThrow().wire();
            var pack = authority.reopenBlobMember(reservation, packOrdinal);
            if (!verified.equals(finalWire) || pack.state() != CatalogWriteObjectState.VERIFIED) {
                throw new IllegalStateException("Original terminal extent pack is not independently verified");
            }
            return Optional.of(verified);
        } catch (NativeDatasetControlRpcException | NativeDatasetWorkerUnavailableException uncertain) {
            deferredExtent(reservation, "extent-members", uncertain);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original extent member outcome is unconfirmed", malformed);
        }
    }

    private Optional<LanceBlobStageInventory> finalizeExtent(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, Execution execution, LanceBlobStageAuthority.ExtentPrefix prefix,
            Runnable requireCurrent) throws InvalidProtocolBufferException {
        var input = LanceBlobExtentStageSeal.request(reservation, prefix.initial(), prefix.verified());
        var request = extentRequest(reservation, issued, execution).setExtentFinalize(input).build();
        requireCurrent.run();
        var result = call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT,
                request, execution.deadline());
        if (result.getState() == LanceBlobStageControlResult.State.ABSENT) {
            // Local canonical generation only, with its original exact input frozen at first entry.
            // A lost response never retries a provider PUT or elects a replacement stage.
            requireCurrent.run();
            result = call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,
                    request, execution.deadline());
        }
        if (result.getState() != LanceBlobStageControlResult.State.PRESENT) return Optional.empty();
        requireCurrent.run();
        return Optional.of(authority.finalizeExtentBlobStage(reservation, issued.invocation(),
                result.getInventory().toByteArray()).wire());
    }

    private boolean transferExtentMember(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, Execution execution, LanceBlobStageInventory wire, int ordinal,
            Function<URI, URI> verifyWorker, Runnable requireCurrent) throws InvalidProtocolBufferException {
        var request = LanceBlobStageMemberRequest.newBuilder()
                .setStage(extentRequest(reservation, issued, execution)).setOrdinal(ordinal)
                .setMember(wire.getMembers(ordinal)).setInventorySha256(wire.getInventorySha256()).build();
        return transferMember(reservation, issued, request, execution, verifyWorker, requireCurrent);
    }

    private static LanceBlobStageControlRequest.Builder extentRequest(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, Execution execution) {
        return request(reservation, issued, execution)
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
    }

    private static void requireExtentTenant(SourcePublicationReservation reservation, Execution execution,
            Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Extent stage differs from its original publication tenant");
        }
        if (reservation.base().version() == 0) {
            LanceBlobExtentProfile.genesis(reservation, execution.catalog());
        }
    }

    /** Both typed origins are independently reopened by the same existing write owner. */
    private static void requireExactExtentOrigin(SourcePublicationReservation reservation, Execution execution,
            LanceBlobExtentStageSeal.Origin origin) {
        if (!origin.binds(reservation)
                || (reservation.base().version() == 0
                        ? !LanceBlobExtentProfile.genesis(reservation, execution.catalog()).equals(origin)
                        : !(origin instanceof LanceBlobExtentStageSeal.PriorExtent))) {
            throw new IllegalStateException("Original extent input differs from its allocated CREATE or APPEND");
        }
    }

    private static void deferredExtent(SourcePublicationReservation reservation, String phase, Exception uncertain) {
        LOG.warn("event=blob_stage_unconfirmed phase={} queryId={} fingerprint={}", phase,
                reservation.executionId(), reservation.fingerprint(), uncertain);
    }

    /** Original one-shot member PUTs, followed by durable ACK and exact-version independent verification. */
    Optional<LanceBlobStageEvidence.StageReceipts> transferMembers(SourcePublicationReservation reservation,
            Execution execution, Function<URI, URI> verifyWorker, Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob members differ from their original publication tenant");
        }
        var issued = authority.reopenBlobStage(reservation).orElseThrow();
        var evidence = authority.reopenBlobInventory(reservation).orElseThrow();
        try {
            for (int ordinal = 0; ordinal < evidence.inventory().getMembersCount(); ordinal++) {
                var request = LanceBlobStageMemberRequest.newBuilder().setStage(request(reservation, issued, execution))
                        .setOrdinal(ordinal).setMember(evidence.inventory().getMembers(ordinal))
                        .setInventorySha256(evidence.inventory().getInventorySha256()).build();
                if (!transferMember(reservation, issued, request, execution, verifyWorker, requireCurrent)) {
                    return Optional.empty();
                }
            }
            return Optional.of(authority.verifiedBlobStage(reservation));
        } catch (NativeDatasetControlRpcException | NativeDatasetWorkerUnavailableException deferred) {
            LOG.warn("event=blob_stage_unconfirmed phase=members queryId={} fingerprint={}",
                    reservation.executionId(), reservation.fingerprint(), deferred);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob member outcome is unconfirmed", malformed);
        }
    }

    private boolean transferMember(SourcePublicationReservation reservation, LanceBlobStageAuthority.StageGrant issued,
            LanceBlobStageMemberRequest request, Execution execution, Function<URI, URI> verifyWorker,
            Runnable requireCurrent) throws InvalidProtocolBufferException {
        int ordinal = request.getOrdinal();
        requireCurrent.run();
        var original = authority.reopenBlobMember(reservation, ordinal);
        if (original.state() == CatalogWriteObjectState.VERIFIED) return true;
        // No new PUT before an independently registered verifier is available. Existing
        // START/ACK evidence remains untouched while waiting for another Worker.
        URI verifier = observer(issued, verifyWorker);
        if (original.acknowledged().isEmpty()) {
            boolean first = original.state() == CatalogWriteObjectState.RESERVED;
            if (first) authority.startBlobMember(reservation, ordinal);
            // START is committed before the one physical PUT. An uncertain
            // original version is only observed on its original live Worker.
            var type = first ? RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT
                    : RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE;
            var result = callMember(URI.create(issued.invocation().workerEndpoint()), type, request,
                    execution.deadline());
            if (result.getState() == LanceBlobStageMemberResult.State.ABSENT) return false;
            // No unrelated operation or cancellation checkpoint before this
            // original actual provider ACK is retained by the durable owner.
            authority.acknowledgeBlobMember(reservation, ordinal, ObjectRevisionCodec.decode(result.getRevision()));
        }
        var receipt = authority.reopenBlobMember(reservation, ordinal).acknowledged().orElseThrow();
        requireCurrent.run();
        var verification = request.toBuilder().setAcknowledgedRevision(ObjectRevisionCodec.encode(receipt)).build();
        var verified = callMember(verifier,
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY,
                verification, execution.deadline());
        authority.confirmBlobMember(reservation, ordinal, receipt,
                HexFormat.of().formatHex(verified.getSha256().toByteArray()));
        return true;
    }

    private LanceBlobStageMemberResult callMember(URI endpoint, RuntimeCommandType type,
            LanceBlobStageMemberRequest request, long deadline) throws InvalidProtocolBufferException {
        LanceBlobStageMemberCodec.requireRequest(type, request);
        var response = client.call(endpoint, RuntimeCommand.newBuilder()
                .setProtocol(CanonicalProtocolIdentity.current()).setCommandType(type).setPayload(Any.pack(request))
                .build(), deadline);
        return LanceBlobStageMemberCodec.requireResult(type, request,
                response.getPayload().unpack(LanceBlobStageMemberResult.class));
    }

    record Retirement(byte[] receipt, LanceBlobRetirementProgress progress,
            LanceBlobStageEvidence.Candidate candidate) {
        Retirement { receipt = receipt.clone(); }
        @Override public byte[] receipt() { return receipt.clone(); }
    }

    /** Same original retirement path for the independently verified extent terminal. */
    Optional<LanceBlobRetirementProgress> retireExtent(SourcePublicationReservation reservation, Execution execution,
            Runnable requireCurrent) {
        requireExtentTenant(reservation, execution, requireCurrent);
        var issued = authority.reopenExtentBlobStage(reservation).orElseThrow();
        var existing = authority.reopenExtentBlobRetirement(reservation);
        byte[] proof;
        try {
            if (existing.isPresent()) {
                proof = existing.orElseThrow();
            } else {
                var inventory = authority.reopenExtentBlobInventory(reservation).orElseThrow();
                if (!inventory.terminal()) return Optional.empty();
                for (int ordinal = 0; ordinal < inventory.memberCount(); ordinal++) {
                    if (authority.reopenBlobMember(reservation, ordinal).state() != CatalogWriteObjectState.VERIFIED) {
                        return Optional.empty();
                    }
                }
                requireCurrent.run();
                var result = call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                        extentRequest(reservation, issued, execution).build(), execution.deadline());
                if (result.getState() != LanceBlobStageControlResult.State.RETIRED) return Optional.empty();
                requireCurrent.run();
                proof = authority.retireExtentBlobStage(reservation, issued.invocation(), result.toByteArray());
            }
            LanceBlobStageRetirement.verify(issued.invocation(), proof);
        } catch (NativeDatasetControlRpcException uncertain) {
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original extent retirement response is unconfirmed", malformed);
        }
        return Optional.of(acknowledgeRetirement(reservation, issued, proof, execution, requireCurrent, true));
    }

    /** Independently observe the same retired original extent through one existing observer issuance. */
    Optional<LanceBlobCandidateObserveResult> observeExtentCandidate(SourcePublicationReservation reservation,
            Execution execution, Function<URI, ObserverTarget> selectWorker, Runnable requireCurrent) {
        return observeExtentCandidate(reservation, execution, selectWorker, requireCurrent, Optional::empty);
    }

    private Optional<LanceBlobCandidateObserveResult> observeExtentCandidate(SourcePublicationReservation reservation,
            Execution execution, Function<URI, ObserverTarget> selectWorker, Runnable requireCurrent,
            Supplier<Optional<LanceBlobExtentSuccessorWitness>> witness) {
        requireExtentTenant(reservation, execution, requireCurrent);
        var durable = authority.reopenExtentBlobCandidate(reservation);
        if (durable.isPresent()) return durable.map(LanceBlobCandidateCodec.ExtentObservation::wire);
        if (authority.reopenExtentBlobCandidateObserver(reservation).isPresent()) return Optional.empty();
        var issued = authority.reopenExtentBlobStage(reservation).orElseThrow();
        var proof = authority.reopenExtentBlobRetirement(reservation);
        if (proof.isEmpty()) return Optional.empty();
        LanceBlobStageRetirement.verify(issued.invocation(), proof.orElseThrow());
        var selection = authority.originalExtentCandidateSelection(reservation);
        var selected = selection.wireSelection();
        if (reservation.base().version() == 0) {
            var creation = LanceBlobExtentProfile.genesis(reservation, execution.catalog());
            if (!selected.hasCreateReservation() || selected.hasAppendBase()
                    || !selected.getCreateReservation().equals(creation.reservation())) {
                throw new IllegalStateException("Original extent observation differs from its CREATE reservation");
            }
        } else if (selected.hasCreateReservation() || !selected.hasAppendBase()) {
            throw new IllegalStateException("Original extent observation differs from its accepted APPEND parent");
        }
        var stage = extentRequest(reservation, issued, execution);
        witness.get().ifPresent(stage::setExtentSuccessorWitness);
        var candidate = LanceBlobCandidateObserveRequest.newBuilder().setStage(stage)
                .setSelection(selection.wireSelection()).build();
        LanceBlobCandidateCodec.requireRequest(candidate);
        try {
            var producer = URI.create(issued.invocation().workerEndpoint());
            var target = selectWorker.apply(producer);
            if (target == null || target.endpoint().equals(producer)) {
                throw new NativeDatasetWorkerUnavailableException();
            }
            var call = LanceBlobCandidateCodec.observerCall(candidate, target.identity());
            var grant = authority.issueExtentBlobCandidateObserver(reservation, call, target.endpoint().toString());
            if (!grant.firstDispatch()) return Optional.empty();
            var request = call.issue(grant.invocation());
            requireCurrent.run();
            var response = client.call(target.endpoint(), RuntimeCommand.newBuilder()
                    .setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE)
                    .setPayload(Any.pack(request)).build(), execution.deadline());
            LanceBlobCandidateCodec.requireResult(request,
                    response.getPayload().unpack(LanceBlobCandidateObserveResult.class));
            requireCurrent.run();
            return Optional.of(authority.observeExtentBlobCandidate(reservation, grant.invocation(), call,
                    response.getPayload().getValue().toByteArray()).wire());
        } catch (NativeDatasetControlRpcException | NativeDatasetWorkerUnavailableException deferred) {
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original extent observation unconfirmed", malformed);
        }
    }

    /** The complete verified cohort precedes local retirement; the exact result precedes receipt ACK. */
    Optional<Retirement> retire(SourcePublicationReservation reservation, Execution execution,
            Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob retirement differs from its original publication tenant");
        }
        var issued = authority.reopenBlobStage(reservation).orElseThrow();
        var retained = authority.verifiedBlobStage(reservation);
        var candidate = authority.reopenBlobInventory(reservation).orElseThrow().candidate(retained);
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
            LOG.warn("event=blob_stage_unconfirmed phase=retire queryId={} fingerprint={}",
                    reservation.executionId(), reservation.fingerprint(), uncertain);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob retirement response is unconfirmed", malformed);
        }
        // Local resource ownership has retired and the actual response is now durable.
        return Optional.of(new Retirement(proof, acknowledgeRetirement(reservation, issued, proof, execution,
                requireCurrent), candidate));
    }

    /** An independently recovered retirement never treats an unreachable Worker as acknowledged. */
    Optional<LanceBlobRetirementProgress> reconcileRetirement(SourcePublicationReservation reservation,
            Execution execution, Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob retirement differs from its original publication tenant");
        }
        var issued = authority.reopenBlobStage(reservation);
        if (issued.isEmpty()) return Optional.empty();
        var proof = authority.reopenBlobRetirement(reservation);
        if (proof.isEmpty()) return Optional.empty();
        return Optional.of(acknowledgeRetirement(reservation, issued.orElseThrow(), proof.orElseThrow(),
                execution, requireCurrent));
    }

    private static final int MAX_RETIREMENT_ACK_ATTEMPTS = 2;
    // Cleanup is not the durable candidate publication proof; reserve most of the
    // admitted operation deadline for the independent observation/publication.
    private static final long MAX_RETIREMENT_ACK_WINDOW_MS = 1_000;

    private LanceBlobRetirementProgress acknowledgeRetirement(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, byte[] proof, Execution execution, Runnable requireCurrent) {
        return acknowledgeRetirement(reservation, issued, proof, execution, requireCurrent, false);
    }

    private LanceBlobRetirementProgress acknowledgeRetirement(SourcePublicationReservation reservation,
            LanceBlobStageAuthority.StageGrant issued, byte[] proof, Execution execution, Runnable requireCurrent,
            boolean extent) {
        LanceBlobStageRetirement.verify(issued.invocation(), proof);
        var request = (extent ? extentRequest(reservation, issued, execution) : request(reservation, issued, execution))
                .setRetirementResponseSha256(ProtocolChecksums.sha256(proof).getDigest()).build();
        long started = System.currentTimeMillis();
        long window = Math.min(MAX_RETIREMENT_ACK_WINDOW_MS, (execution.deadline() - started) / 4);
        if (window <= 0) {
            return LanceBlobRetirementProgress.observed(issued.invocation(), proof,
                    LanceBlobRetirementState.UNRESOLVED, 0);
        }
        long cleanupDeadline = started + window;
        int attempts = 0;
        for (int attempt = 0; attempt < MAX_RETIREMENT_ACK_ATTEMPTS; attempt++) {
            if (Thread.currentThread().isInterrupted()) break;
            requireCurrent.run();
            long now = System.currentTimeMillis();
            long remaining = cleanupDeadline - now;
            if (remaining < 10) break;
            long deadline = now + Math.max(1, remaining / (MAX_RETIREMENT_ACK_ATTEMPTS - attempt));
            try {
                // Explicit ACKNOWLEDGED or ABSENT only, validated by the control codec.
                attempts++;
                var result = call(issued, RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                        request, deadline);
                var state = result.getState() == LanceBlobStageControlResult.State.ACKNOWLEDGED
                        ? LanceBlobRetirementState.ACKNOWLEDGED : LanceBlobRetirementState.ABSENT;
                return LanceBlobRetirementProgress.observed(issued.invocation(), proof, state, attempts);
            } catch (NativeDatasetControlRpcException | InvalidProtocolBufferException uncertain) {
                // Reconcile the same original response, never rerun a retired stage.
            }
        }
        return LanceBlobRetirementProgress.observed(issued.invocation(), proof,
                LanceBlobRetirementState.UNRESOLVED, attempts);
    }

    /** Read the actual durable candidate independently of the original retired SDK Worker. */
    Optional<LanceBlobCandidateObserveResult> observeCandidate(SourcePublicationReservation reservation,
            Execution execution, Function<URI, ObserverTarget> selectWorker, Runnable requireCurrent) {
        requireCurrent.run();
        if (!execution.security().getTenantId().equals(reservation.base().key().tenant())) {
            throw new IllegalArgumentException("Blob candidate differs from its original publication tenant");
        }
        var durable = authority.reopenBlobCandidate(reservation);
        if (durable.isPresent()) return durable.map(LanceBlobStageAuthority.ObservedCandidate::observation);
        if (authority.reopenBlobCandidateObserver(reservation).isPresent()) {
            // The original call may still be active or returned only an unconfirmed response.
            // Its durable one-shot issuance is not another dispatch grant.
            return Optional.empty();
        }
        var issued = authority.reopenBlobStage(reservation).orElseThrow();
        var proof = authority.reopenBlobRetirement(reservation);
        if (proof.isEmpty()) return Optional.empty();
        LanceBlobStageRetirement.verify(issued.invocation(), proof.orElseThrow());
        var candidate = authority.reopenBlobInventory(reservation).orElseThrow()
                .candidate(authority.verifiedBlobStage(reservation));
        var original = reservation.base().version() == 0 ? Optional
                .<org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest>empty()
                : Optional.of(authority.originalBlobInputRequest(reservation, issued.expected()));
        var parent = original.flatMap(
                org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest::appendParent);
        var media = original.map(value -> value.wireRequest().getAllocation())
                .filter(org.pangrova.protocol.v2.OriginalArrowInputAllocation::hasRetainedMedia)
                .map(org.pangrova.protocol.v2.OriginalArrowInputAllocation::getRetainedMedia);
        var file = original.map(value -> value.wireRequest().getAllocation())
                .filter(org.pangrova.protocol.v2.OriginalArrowInputAllocation::hasRetainedFile)
                .map(input -> org.pangrova.protocol.catalog.OriginalRetainedFile.require(
                        input.getRetainedFile(), reservation.executionId(), reservation.base().key().tenant()));
        var selection = LanceBlobCandidateCodec.selection(candidate, issued.expected(), proof.orElseThrow(),
                parent, media, file);
        var candidateRequest = LanceBlobCandidateObserveRequest.newBuilder()
                .setStage(request(reservation, issued, execution)).setSelection(selection.wireSelection()).build();
        LanceBlobCandidateCodec.requireRequest(candidateRequest);
        requireCurrent.run();
        try {
            URI producer = URI.create(issued.invocation().workerEndpoint());
            var target = selectWorker.apply(producer);
            if (target == null || target.endpoint().equals(producer)) {
                throw new NativeDatasetWorkerUnavailableException();
            }
            var call = LanceBlobCandidateCodec.observerCall(candidateRequest, target.identity());
            var grant = authority.issueBlobCandidateObserver(reservation, call, target.endpoint().toString());
            if (!grant.firstDispatch()) return Optional.empty();
            var request = call.issue(grant.invocation());
            LanceBlobCandidateCodec.requireRequest(request);
            requireCurrent.run();
            var response = client.call(target.endpoint(), RuntimeCommand.newBuilder()
                    .setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_CANDIDATE_OBSERVE)
                    .setPayload(Any.pack(request)).build(), execution.deadline());
            LanceBlobCandidateCodec.requireResult(request,
                    response.getPayload().unpack(LanceBlobCandidateObserveResult.class));
            requireCurrent.run();
            var retained = authority.observeBlobCandidate(reservation, grant.invocation(),
                    call, response.getPayload().getValue().toByteArray());
            return Optional.of(retained.observation());
        } catch (NativeDatasetControlRpcException | NativeDatasetWorkerUnavailableException deferred) {
            LOG.warn("event=blob_stage_unconfirmed phase=observe queryId={} fingerprint={}",
                    reservation.executionId(), reservation.fingerprint(), deferred);
            return Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new NativeDatasetControlRpcException("Original Blob candidate observation unconfirmed", malformed);
        }
    }

    private static URI observer(LanceBlobStageAuthority.StageGrant stage, Function<URI, URI> selector) {
        URI producer = URI.create(stage.invocation().workerEndpoint());
        URI selected = selector.apply(producer);
        if (selected == null || producer.equals(selected)) {
            throw new NativeDatasetWorkerUnavailableException();
        }
        return selected;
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
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setDatasetUri(reservation.base().datasetUri()).setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(reservation.exactRevisionScopeSha256())));
    }

}
