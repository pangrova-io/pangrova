package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.RealtimeInitializationOperation;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.Objects;

/** Original independent empty-v2 metadata observation, projected at the catalog protocol edge. */
public final class RealtimeEventInitializationEvidence {
    private RealtimeEventInitializationEvidence() {}

    /** Verify the original empty CREATE and return both immutable object receipts. */
    public static Verified emptyCreate(PrepareRealtimeEventInitializationRequest request) {
        var source = NativeRealtimeEventInitializationCodec.requireRequest(request);
        return new Verified(NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(),
                request.getSource().getExactReceipts().getManifest()),
                NativeDatasetReadReceiptCodec.decodeObject(source.datasetUri(), request.getBaseTransaction()));
    }

    /** Authenticated registered-worker projection used only by the existing catalog owner. */
    public static final class CommandProof {
        private final RealtimeInitializationOperation operation;
        private final PrepareRealtimeEventInitializationRequest original;
        private final ObserveRealtimeEventInitializationRequest observation;

        private CommandProof(RealtimeInitializationOperation operation,
                PrepareRealtimeEventInitializationRequest original,
                ObserveRealtimeEventInitializationRequest observation) {
            this.operation = operation;
            this.original = original;
            this.observation = observation;
        }

        public RealtimeInitializationOperation operation() { return operation; }
        public AcceptedSourceSnapshot source() {
            return NativeRealtimeEventInitializationCodec.requireRequest(original);
        }
        public String executionId() { return original.getExecutionId(); }
        public String principal() { return original.getSecurity().getPrincipal(); }
        public String fingerprint() { return original.getSource().getIntent().getPublicationIntentId(); }
        public String ownerId() { return owner().getOwnerId(); }
        public String ownerIncarnation() { return owner().getOwnerIncarnation(); }
        public long fencingToken() { return owner().getFencingToken(); }
        public long deadlineEpochMs() {
            return observation == null ? original.getDeadlineEpochMs() : observation.getDeadlineEpochMs();
        }
        private ExecutionOwnerIdentity owner() {
            return observation == null ? original.getExecutionOwner() : observation.getExecutionOwner();
        }
        public void requirePreparation(PrepareRealtimeEventInitializationRequest issued) {
            if (observation != null || !original.equals(issued)) {
                throw new IllegalArgumentException("Realtime command differs from the active preparation");
            }
        }

        public void requirePreparation(Issuance issued) {
            if (!java.util.Arrays.equals(original.toByteArray(), issued.request().bytes())) {
                throw new IllegalArgumentException("Realtime command differs from original issued bytes");
            }
        }
        /** Decode the original exact observed receipt pair. */
        public Verified outputs() {
            if (observation == null) throw new IllegalStateException("No observation output receipt pair");
            var root = source().datasetUri();
            return new Verified(NativeDatasetReadReceiptCodec.decodeObject(root, observation.getCandidateManifest()),
                    NativeDatasetReadReceiptCodec.decodeObject(root, observation.getCandidateTransaction()));
        }
        public void requireObservation(Observation issued) {
            if (observation == null || !observation.equals(issued.wire)) {
                throw new IllegalArgumentException("Realtime command differs from original independent observation");
            }
        }
    }

    /** Project the command already bound to the authenticated registered process. */
    public static CommandProof commandProof(RuntimeCommand command, String workerId,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Realtime initialization requires its original canonical envelope");
        }
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION -> {
                var request = command.getPayload().unpack(PrepareRealtimeEventInitializationRequest.class);
                NativeRealtimeEventInitializationCodec.requireRequest(request);
                requirePeer(workerId, peer, request.getTargetWorkerId(), request.getTargetWorker());
                yield new CommandProof(RealtimeInitializationOperation.PREPARE, request, null);
            }
            case RUNTIME_COMMAND_TYPE_OBSERVE_REALTIME_EVENT_INITIALIZATION -> {
                var request = command.getPayload().unpack(ObserveRealtimeEventInitializationRequest.class);
                NativeRealtimeEventInitializationCodec.requireObservationRequest(request);
                requirePeer(workerId, peer, request.getTargetWorkerId(), request.getTargetWorker());
                yield new CommandProof(RealtimeInitializationOperation.OBSERVE, request.getPreparation(), request);
            }
            default -> throw new IllegalArgumentException("Not an original realtime initialization command");
        };
    }

    private static void requirePeer(String worker,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity peer,
            String target, WorkerExecutionIdentity identity) {
        if (!worker.equals(target) || !peer.toProto().equals(identity)) {
            throw new IllegalArgumentException("Realtime initialization targets another registered Worker");
        }
    }

    public record Verified(ExactReceipt manifest, ExactReceipt transaction) {
        public Verified {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(transaction);
        }

        /** Require both immutable receipts to be the original frozen metadata outputs. */
        public void requireOriginal(Issuance original) {
            if (!original.frozenEventOutput(SourceMutationOutputKind.MANIFEST).output()
                    .verified(manifest.revision(), manifest.sha256()).equals(manifest)
                    || !original.frozenEventOutput(SourceMutationOutputKind.TRANSACTION).output()
                        .verified(transaction.revision(), transaction.sha256()).equals(transaction)) {
                throw new IllegalArgumentException("Initialization receipts differ from original joined bytes");
            }
        }
    }

    public static final class Observation {
        private final ObserveRealtimeEventInitializationRequest wire;
        private final Verified outputs;

        private Observation(ObserveRealtimeEventInitializationRequest wire, Verified outputs) {
            this.wire = wire;
            this.outputs = outputs;
        }

        public ObserveRealtimeEventInitializationRequest request() { return wire; }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return Sha256Digests.sha256().digest(bytes()); }
        public String ownerId() { return wire.getExecutionOwner().getOwnerId(); }
        public String ownerIncarnation() { return wire.getExecutionOwner().getOwnerIncarnation(); }
        public long fencingToken() { return wire.getExecutionOwner().getFencingToken(); }
        public long deadlineEpochMs() { return wire.getDeadlineEpochMs(); }
        public Verified outputs() { return outputs; }
        public boolean same(Observation other) { return wire.equals(other.wire) && outputs.equals(other.outputs); }

        public void requireOriginal(Issuance original) {
            var expected = observe(original, outputs, wire.getExecutionOwner(), wire.getControlEpoch(),
                    wire.getDeadlineEpochMs(), wire.getTargetWorkerId(), wire.getTargetWorker());
            if (!same(expected)) throw new IllegalArgumentException("Initialization observation differs from original");
        }
    }

    /** Construct the exact separate observation command from the original joined candidate. */
    public static Observation observe(Issuance original, Verified outputs, ExecutionOwnerIdentity owner,
            long epoch, long deadline, String targetWorkerId, WorkerExecutionIdentity targetWorker) {
        outputs.requireOriginal(original);
        try {
            var preparation = PrepareRealtimeEventInitializationRequest.parseFrom(original.request().bytes());
            var joined = PrepareRealtimeEventInitializationResult.parseFrom(original.joined().orElseThrow().bytes());
            return observe(original.reservation(), preparation, joined, outputs, owner, epoch, deadline,
                    targetWorkerId, targetWorker);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Original realtime preparation is malformed", malformed);
        }
    }

    /** Verify both original slots against the SDK candidate before asking a separate process to read them. */
    public static Observation observe(org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            PrepareRealtimeEventInitializationRequest preparation, PrepareRealtimeEventInitializationResult joined,
            Verified outputs, ExecutionOwnerIdentity owner, long epoch, long deadline,
            String targetWorkerId, WorkerExecutionIdentity targetWorker) {
        return new Observation(NativeRealtimeEventInitializationCodec.observe(reservation,
                preparation, joined, outputs.manifest(), outputs.transaction(), owner, epoch, deadline,
                targetWorkerId, targetWorker), outputs);
    }

    /** Reopen the same durable observation request and exact verified output pair. */
    public static Observation reopenObservation(Issuance original, Verified outputs, byte[] bytes) {
        try {
            var wire = ObserveRealtimeEventInitializationRequest.parseFrom(bytes);
            var reopened = new Observation(wire, outputs);
            reopened.requireOriginal(original);
            return reopened;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Original realtime observation is malformed", malformed);
        }
    }

    public static final class Observed {
        private final Observation original;
        private final ObserveRealtimeEventInitializationResult wire;

        private Observed(Observation original, ObserveRealtimeEventInitializationResult wire) {
            this.original = original;
            this.wire = wire;
        }

        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return Sha256Digests.sha256().digest(bytes()); }
        public String eventStoreIncarnation() { return wire.getEventStoreIncarnation(); }
        public boolean same(Observed other) {
            return original.same(other.original) && wire.equals(other.wire);
        }

        /** Validate the independent response against the exact original observation. */
        public void requireOriginal(Observation observation) {
            if (!original.same(observation)) {
                throw new IllegalArgumentException("Realtime result belongs to another independent observation");
            }
            NativeRealtimeEventInitializationCodec.requireObservationResult(observation.wire, wire);
        }
    }

    /** Reopen the immutable independent SDK response. */
    public static Observed reopenObserved(Observation original, byte[] bytes) {
        try {
            var wire = ObserveRealtimeEventInitializationResult.parseFrom(bytes);
            var observed = new Observed(original, wire);
            observed.requireOriginal(original);
            return observed;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Original realtime observation result is malformed", malformed);
        }
    }
}
