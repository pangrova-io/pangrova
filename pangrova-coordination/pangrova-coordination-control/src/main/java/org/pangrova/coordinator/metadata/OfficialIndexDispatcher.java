package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.catalog.enums.LanceIndexObjectRole;
import com.google.protobuf.Any;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexCandidate;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveResult;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareResult;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Original one-shot SDK index producer, independent exact versions, separate SDK observation and atomic adoption. */
final class OfficialIndexDispatcher {
    record Target(URI endpoint, LanceOfficialIndexEvidence.Worker worker) {
        Target {
            Objects.requireNonNull(endpoint);
            Objects.requireNonNull(worker);
        }
    }

    private final LanceOfficialIndexAuthority authority;
    private final NativeDatasetControlClient client;

    OfficialIndexDispatcher(LanceOfficialIndexAuthority authority, NativeDatasetControlClient client) {
        this.authority = Objects.requireNonNull(authority);
        this.client = Objects.requireNonNull(client);
    }

    SourceSnapshot complete(LanceOfficialIndexAuthority.Issued issued, ObjectStoreAccessor storage,
            ObjectLocation location, Supplier<SourceMutationLease> leases,
            Function<LanceOfficialIndexEvidence.Worker, Target> originalTarget,
            Supplier<Target> observer, long observerReadBytes) throws IOException {
        var original = issued;
        if (original.joined().isEmpty()) {
            original = prepare(original, leases.get(), originalTarget);
        }
        var previous = authority.reopenIndexObservation(original);
        LanceOfficialIndexAuthority.ObservationIssued observation;
        if (previous.isPresent()) {
            observation = previous.orElseThrow();
            if (observation.request().wire().getObjectReadBudgetBytes() != observerReadBytes) {
                throw new IllegalArgumentException("Official index retry differs from its original observation budget");
            }
        } else {
            stageOutputs(original, storage, location, leases, originalTarget);
            var prepared = original.joined().orElseThrow();
            var verified = LanceOfficialIndexEvidence.requireVerified(
                    prepared, authority.verifiedIndexOutputs(original));
            var lease = leases.get();
            lease.requireCurrent().run();
            var selected = observer.get();
            var request = LanceOfficialIndexEvidence.observe(prepared, verified,
                    evidenceLease(lease), selected.worker(), observerReadBytes);
            observation = authority.issueIndexObservation(original, request, selected.endpoint().toString());
            observation = observe(original, observation, lease);
        }
        var observed = observation.joined().orElseThrow(() ->
                new IllegalStateException("Original index observation outcome is unknown; no redispatch"));
        // The durable publication is accepted atomically by the original authority, not by a Native acknowledgment.
        var accepted = authority.adoptIndex(original, observation);
        retire(original, observed, leases.get(), originalTarget);
        return accepted;
    }

    private LanceOfficialIndexAuthority.Issued prepare(LanceOfficialIndexAuthority.Issued issued,
            SourceMutationLease lease, Function<LanceOfficialIndexEvidence.Worker, Target> target) throws IOException {
        lease.requireCurrent().run();
        var request = issued.request();
        if (!issued.firstDispatch()
                || !request.lease().ownerId().equals(lease.owner().getOwnerId())
                || !request.lease().ownerIncarnation().equals(lease.owner().getOwnerIncarnation())
                || request.lease().ownerToken() != lease.owner().getFencingToken()
                || request.lease().controlEpoch() != lease.epoch()
                || request.lease().deadlineMs() > lease.deadline()
                || request.lease().deadlineMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original official index preparation is unknown; no redispatch");
        }
        var selected = target.apply(request.worker());
        requireOriginalEndpoint(issued, selected);
        var response = client.call(selected.endpoint(), command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX, request.wire()),
                request.lease().deadlineMs());
        var result = LanceOfficialIndexEvidence.prepared(request,
                response.getPayload().unpack(LanceOfficialIndexPrepareResult.class));
        lease.requireCurrent().run();
        return authority.joinIndex(issued, result);
    }

    private void stageOutputs(LanceOfficialIndexAuthority.Issued original,
            ObjectStoreAccessor storage, ObjectLocation location, Supplier<SourceMutationLease> leases,
            Function<LanceOfficialIndexEvidence.Worker, Target> originalTarget) throws IOException {
        var prepared = original.joined().orElseThrow();
        for (var output : prepared.candidate().outputs()) {
            var exact = ReservedObjectTransfer.preflight(storage, location, output.relativePath(),
                    output.target().sizeBytes(), output.sha256());
            if (!exact.target().equals(output.target())) {
                throw new IllegalArgumentException("Index output differs from its original exact provider route");
            }
        }
        var slots = authority.reserveIndexOutputs(original);
        for (int ordinal = 0; ordinal < slots.size(); ordinal++) {
            var row = slots.get(ordinal);
            var slot = row.slot();
            var output = slot.output();
            var lease = leases.get();
            lease.requireCurrent().run();
            var revision = switch (row.state()) {
                case RESERVED -> submit(original, slot, ordinal, storage, location, lease, originalTarget);
                case STARTED -> throw new IllegalStateException(
                        "Original index output outcome is unknown; no PUT retry");
                case ACKNOWLEDGED -> reopenAcknowledged(original, row, ordinal, lease, originalTarget);
                case VERIFIED -> row.revision().orElseThrow();
            };
            // Independent S3 SDK exact-version HEAD/ranged readback, never the producer's current key or bytes.
            var proof = ReservedObjectTransfer.verifyOriginal(storage, location, output.relativePath(),
                    new ReservedObjectTransfer.Intent(output.target(), output.sha256()), revision,
                    lease.requireCurrent());
            authority.confirmIndexOutput(original, slot, proof.revision(), proof.sha256());
        }
    }

    private org.pangrova.common.file.ExactObjectRevision submit(LanceOfficialIndexAuthority.Issued original,
            LanceOfficialIndexAuthority.Slot slot, int ordinal, ObjectStoreAccessor storage, ObjectLocation location,
            SourceMutationLease lease, Function<LanceOfficialIndexEvidence.Worker, Target> originalTarget)
            throws IOException {
        var prepared = original.joined().orElseThrow();
        var output = slot.output();
        org.pangrova.common.file.ExactObjectRevision revision;
        if (output.role() == LanceIndexObjectRole.INDEX) {
            var worker = originalTarget.apply(original.request().worker());
            requireOriginalEndpoint(original, worker);
            var request = LanceOfficialIndexEvidence.memberPut(prepared, slot.id(), ordinal, evidenceLease(lease),
                    Optional.empty());
            authority.startIndexOutput(original, slot);
            var response = client.call(worker.endpoint(), command(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER, request),
                    lease.deadline());
            var acknowledged = LanceOfficialIndexEvidence.requireMemberPut(prepared, request,
                    response.getPayload().unpack(LanceOfficialIndexMemberPutResult.class));
            revision = acknowledged.receipt().revision();
            // An actual successful provider response is retained even while its payload owner is not joined.
            authority.acknowledgeIndexOutput(original, slot, revision);
            if (!acknowledged.sdkJoined()) {
                throw new IllegalStateException(
                        "Original index payload has not joined; retain its acknowledged version");
            }
            return revision;
        } else {
            var bytes = prepared.candidate().metadataBytes(output).orElseThrow();
            try (var input = bytes.newInput()) {
                authority.startIndexOutput(original, slot);
                revision = ReservedObjectTransfer.putOriginal(storage, location, output.relativePath(),
                        output.target(), input, "application/octet-stream");
            }
        }
        // Preserve the actual synchronous provider acknowledgement before independent observation.
        authority.acknowledgeIndexOutput(original, slot, revision);
        return revision;
    }

    private org.pangrova.common.file.ExactObjectRevision reopenAcknowledged(
            LanceOfficialIndexAuthority.Issued original, LanceOfficialIndexAuthority.Recorded row, int ordinal,
            SourceMutationLease lease, Function<LanceOfficialIndexEvidence.Worker, Target> originalTarget)
            throws IOException {
        var slot = row.slot();
        var exact = row.revision().orElseThrow();
        if (slot.output().role() != LanceIndexObjectRole.INDEX) return exact;
        var prepared = original.joined().orElseThrow();
        var worker = originalTarget.apply(original.request().worker());
        requireOriginalEndpoint(original, worker);
        // This command is explicitly a read-only reopen of the actual already-durable receipt, never another PUT.
        var request = LanceOfficialIndexEvidence.memberPut(prepared, slot.id(), ordinal, evidenceLease(lease),
                Optional.of(exact));
        var response = client.call(worker.endpoint(), command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER, request), lease.deadline());
        var acknowledged = LanceOfficialIndexEvidence.requireMemberPut(prepared, request,
                response.getPayload().unpack(LanceOfficialIndexMemberPutResult.class));
        if (!acknowledged.sdkJoined()) {
            throw new IllegalStateException("Original index payload remains unjoined; no independent confirmation");
        }
        return acknowledged.receipt().revision();
    }

    private LanceOfficialIndexAuthority.ObservationIssued observe(LanceOfficialIndexAuthority.Issued original,
            LanceOfficialIndexAuthority.ObservationIssued observation, SourceMutationLease lease) throws IOException {
        lease.requireCurrent().run();
        if (!observation.firstDispatch()) {
            throw new IllegalStateException("Original official index observation outcome is unknown; no redispatch");
        }
        var request = observation.request();
        var response = client.call(URI.create(observation.invocation().workerEndpoint()), command(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX, request.wire()),
                request.lease().deadlineMs());
        var actual = LanceOfficialIndexEvidence.observed(request,
                response.getPayload().unpack(LanceOfficialIndexObserveResult.class));
        lease.requireCurrent().run();
        return authority.joinIndexObservation(original, observation, actual);
    }

    private void retire(LanceOfficialIndexAuthority.Issued original, LanceOfficialIndexEvidence.Observed observed,
            SourceMutationLease lease, Function<LanceOfficialIndexEvidence.Worker, Target> originalTarget)
            throws IOException {
        lease.requireCurrent().run();
        try {
            var worker = originalTarget.apply(original.request().worker());
            requireOriginalEndpoint(original, worker);
            var request = LanceOfficialIndexEvidence.retire(observed, evidenceLease(lease));
            var response = client.call(worker.endpoint(), command(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_RETIRE_LANCE_OFFICIAL_INDEX, request), lease.deadline());
            LanceOfficialIndexEvidence.requireRetired(observed,
                    response.getPayload().unpack(LanceOfficialIndexRetireResult.class));
        } catch (IOException | RuntimeException unconfirmed) {
            throw new IOException("Official index is accepted; original local stage retirement is unconfirmed",
                    unconfirmed);
        }
    }

    private static void requireOriginalEndpoint(LanceOfficialIndexAuthority.Issued original, Target selected) {
        if (!selected.endpoint().toString().equals(original.invocation().workerEndpoint())
                || !selected.worker().equals(original.request().worker())) {
            throw new IllegalStateException("Index stage requires its original registered Worker process");
        }
    }

    static LanceOfficialIndexEvidence.Lease evidenceLease(SourceMutationLease lease) {
        return new LanceOfficialIndexEvidence.Lease(lease.owner().getOwnerId(),
                lease.owner().getOwnerIncarnation(), lease.owner().getFencingToken(), lease.epoch(), lease.deadline());
    }

    private static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message body) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setCommandType(type)
                .setPayload(Any.pack(body)).build();
    }
}
