package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ApplyShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ReadOriginalShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyCut;
import org.pangrova.protocol.meta.v1.ShuffleCustodyObservation;
import org.pangrova.protocol.meta.v1.ShuffleCustodyOwner;
import org.pangrova.protocol.meta.v1.ShuffleCustodyReceipt;
import org.pangrova.protocol.meta.v1.ShuffleCustodyRoute;
import org.pangrova.protocol.meta.v1.ShuffleCustodyServiceGrpc;
import org.pangrova.protocol.meta.v1.ShuffleProof;
import org.pangrova.protocol.meta.v1.ShuffleProofRequest;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.shuffle.codec.ShuffleCustodyIntent;
import org.pangrova.protocol.shuffle.codec.ShuffleEvidencePages;
import org.pangrova.protocol.shuffle.codec.ShuffleIssuanceRoster;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.UUID;

/** A single conditional publication under one live Coordinator grant and absolute deadline. */
@Internal
public final class ShuffleProofClient {
    private static final int MAX_REQUEST = 20 * 1024;
    private static final int MAX_REPLY = 32 * 1024;
    private final Channel channel;
    private ShuffleCustodyRoute route;
    private final ShuffleCustodyOwner owner;
    private final MetaCallDeadline workflow;
    private final ShuffleEvidencePages pages = new ShuffleEvidencePages();
    private final ShuffleProof selected;

    ShuffleProofClient(Channel channel, ReadRoute custody, ReadRoute execution, ExecutionAnchor grant,
            long enrollment, Instant deadline, MetaCallDeadline workflow) {
        this.channel = channel;
        this.workflow = workflow;
        owner = ShuffleCustodyOwner.newBuilder().setQueryId(grant.executionId()).setOwnerId(grant.ownerId())
                .setOwnerIncarnation(grant.ownerIncarnation()).setFencingToken(grant.fencingToken()).build();
        route = ShuffleCustodyRoute.newBuilder().setCustody(custody).setExecution(execution)
                .setActorId(grant.ownerId()).setProcessIncarnation(grant.ownerIncarnation())
                .setEnrollmentRevision(enrollment)
                .setNamespaceSha256(ShuffleEvidencePages.digest(ByteString.copyFromUtf8(grant.executionId())))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        selected = read(ByteString.EMPTY);
        if (selected.getEventId().size() != 16 || selected.getAdmissionSha256().size() != 32
                || selected.getRecoveryState() < 0 || selected.getRecoveryState() > 1
                || selected.getRevision() < 0 || selected.getRootSha256().size() != (empty() ? 0 : 32)) {
            throw new IllegalStateException("Invalid Meta Shuffle proof selection");
        }
    }

    public boolean empty() { return selected.getRevision() == 0; }

    public boolean recovering() { return selected.getRecoveryState() == 1; }

    public void limit(Instant deadline) {
        workflow.limit(deadline);
        if (deadline.isBefore(MetaWireCodec.decodeInstant(route.getAbsoluteDeadline()))) {
            route = route.toBuilder().setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        }
    }

    public boolean terminal() { return selected.getTerminal(); }

    public UUID event() {
        var bytes = selected.getEventId().asReadOnlyByteBuffer();
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    public ByteString admission() { return selected.getAdmissionSha256(); }

    private void requireCut(ShuffleCustodyCut cut) {
        if (!cut.getCustody().equals(route.getCustody()) || !cut.getExecution().equals(route.getExecution())
                || !cut.getNamespaceSha256().equals(route.getNamespaceSha256()) || !cut.hasObservedAt()
                || !MetaWireCodec.decodeInstant(cut.getObservedAt()).isBefore(
                        MetaWireCodec.decodeInstant(route.getAbsoluteDeadline()))) {
            throw new IllegalStateException("Shuffle observation differs from the selected authority");
        }
        MetaWireCodec.requireLog(cut.getApplied());
        workflow.requireLive();
    }

    private ShuffleProof read(ByteString key) {
        var request = ReadShuffleCustodyRequest.newBuilder().setAuthority(route).setProof(
                ShuffleProofRequest.newBuilder().setCoordinator(true).setOwner(owner).setPageSha256(key)).build();
        var response = MetaClient.unary(channel, MetaWireCodec.boundedResponse(
                ShuffleCustodyServiceGrpc.getReadShuffleCustodyMethod(), ShuffleCustodyObservation.parser(),
                MAX_REPLY), request, MAX_REQUEST, workflow);
        requireCut(response.getCut());
        if (!response.hasProof() || response.getProof().getRevision() > response.getCut().getApplied().getIndex()) {
            throw new IllegalStateException("Missing Shuffle evidence");
        }
        var proof = response.getProof();
        workflow.limit(MetaWireCodec.decodeInstant(proof.getExpiresAt()));
        if (!key.isEmpty() && (!proof.getEventId().equals(selected.getEventId())
                || !proof.getAdmissionSha256().equals(selected.getAdmissionSha256())
                || proof.getRevision() != selected.getRevision()
                || !proof.getRootSha256().equals(selected.getRootSha256())
                || proof.getTerminal() != selected.getTerminal()
                || proof.getRecoveryState() != selected.getRecoveryState())) {
            throw new IllegalStateException("Shuffle evidence changed while reading");
        }
        return proof;
    }

    public ShuffleRecoveryEvidence evidence() {
        if (empty()) return ShuffleRecoveryEvidence.getDefaultInstance();
        var value = pages.read(selected.getRootSha256(), key -> read(key).getPage());
        var decoded = MetaWireCodec.parseBounded(value.toByteArray(), ShuffleRecoveryEvidence.parser(),
                16 * 1024 * 1024);
        MetaWireCodec.requireKnown(decoded);
        var roster = ShuffleIssuanceRoster.encode(owner.getQueryId(), decoded);
        if (decoded.getCheckpoint().isEmpty() == selected.getRecoverable()
                || !ShuffleEvidencePages.digest(roster).equals(selected.getRosterSha256())
                || !decoded.toByteString().equals(value)) {
            throw new IllegalStateException("Invalid canonical Shuffle checkpoint");
        }
        return decoded;
    }

    public void publish(ShuffleRecoveryEvidence evidence) {
        if (evidence.getCheckpoint().size() > 65_536
                || evidence.getTasksCount() > 128 || evidence.getAllocationsCount() > 128) {
            throw new IllegalArgumentException("Invalid Shuffle evidence");
        }
        var roster = ShuffleIssuanceRoster.encode(owner.getQueryId(), evidence);
        boolean resumable = !evidence.getCheckpoint().isEmpty();
        var emptyRoster = ByteString.copyFrom(new byte[] {0});
        var root = pages.stage(evidence.toByteString(), (hash, page) -> submit(hash, page, emptyRoster, resumable));
        submit(root, ByteString.EMPTY, roster, resumable);
    }

    private ByteString encode(ByteString op, ByteString digest, ByteString page,
            ByteString roster, boolean resumable) {
        var raw = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(raw)) {
            ShuffleCustodyIntent.prefix(out, route, op.toByteArray());
            out.writeByte(page.isEmpty() ? 6 : 5);
            ShuffleCustodyIntent.text(out, owner.getQueryId());
            ShuffleCustodyIntent.text(out, owner.getOwnerId());
            ShuffleCustodyIntent.text(out, owner.getOwnerIncarnation());
            out.writeLong(owner.getFencingToken());
            selected.getEventId().writeTo(out);
            selected.getAdmissionSha256().writeTo(out);
            out.writeLong(selected.getRevision());
            digest.writeTo(out);
            out.writeBoolean(resumable);
            roster.writeTo(out);
            if (!page.isEmpty()) {
                ShuffleCustodyIntent.text(out, owner.getQueryId());
                ShuffleCustodyIntent.framed(out, page.toByteArray());
            }
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid Shuffle proof", failure);
        }
        return ByteString.copyFrom(raw.toByteArray());
    }

    private void submit(ByteString digest, ByteString page, ByteString roster, boolean resumable) {
        var id = UUID.randomUUID();
        var op = ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array());
        var body = encode(op, digest, page, roster, resumable);
        var hash = ShuffleEvidencePages.digest(body);
        var request = ApplyShuffleCustodyRequest.newBuilder().setCanonicalIntent(body).setIntentSha256(hash).build();
        var receipt = submitOnce(channel, route, op, request, workflow);
        requireCut(receipt.getCut());
        if (receipt.getCommittedRevision() <= selected.getRevision()
                || receipt.getCommittedRevision() > receipt.getCut().getApplied().getIndex()) {
            throw new IllegalStateException("Shuffle receipt differs from original proof");
        }
    }

    static ShuffleCustodyReceipt submitOnce(Channel channel, ShuffleCustodyRoute route, ByteString op,
            ApplyShuffleCustodyRequest request, MetaCallDeadline workflow) {
        var hash = request.getIntentSha256();
        ShuffleCustodyReceipt receipt;
        try {
            receipt = MetaUnaryInvoker.submitBeforeLookup(channel, MetaWireCodec.boundedResponse(
                    ShuffleCustodyServiceGrpc.getApplyShuffleCustodyMethod(), ShuffleCustodyReceipt.parser(),
                    MAX_REPLY), request, MAX_REQUEST, workflow);
        } catch (StatusRuntimeException failure) {
            switch (failure.getStatus().getCode()) {
                case DEADLINE_EXCEEDED, UNKNOWN, CANCELLED, UNAVAILABLE ->
                    receipt = original(channel, route, op, hash, workflow, failure);
                default -> throw failure;
            }
        }
        if (!hash.equals(receipt.getIntentSha256()) || !op.equals(receipt.getOperationId())) {
            throw new IllegalStateException("Shuffle receipt differs from original proof");
        }
        return receipt;
    }

    private static ShuffleCustodyReceipt original(Channel channel, ShuffleCustodyRoute route, ByteString operation,
            ByteString hash, MetaCallDeadline workflow, StatusRuntimeException failure) {
        var request = ReadOriginalShuffleCustodyRequest.newBuilder().setAuthority(route)
                .setOperationId(operation).setIntentSha256(hash).build();
        try {
            return MetaClient.unary(channel, MetaWireCodec.boundedResponse(
                    ShuffleCustodyServiceGrpc.getReadOriginalShuffleCustodyMethod(), ShuffleCustodyReceipt.parser(),
                    MAX_REPLY), request, MAX_REQUEST, workflow);
        } catch (StatusRuntimeException unresolved) {
            unresolved.addSuppressed(failure);
            var hex = java.util.HexFormat.of();
            throw new IllegalStateException("Unresolved Shuffle proof operation " + hex.formatHex(operation.toByteArray())
                    + " intent " + hex.formatHex(hash.toByteArray()), unresolved);
        }
    }
}
