package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority.Recorded;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority.Slot;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract.Issued;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventSlotRequest;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventSlotResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One private event fragment per sealed task, with a single non-replayable PUT entry. */
@Internal
public final class RealtimeEventSlotClient {
    private static final int MAX_FRAME = 64 * 1024;
    private static final int MAX_TEXT = 1024;
    private static final int RESERVE = 1;
    private static final int START = 2;
    private static final int ACK = 3;
    private static final int VERIFY = 4;
    private static final String ERROR = "Invalid original event slot";
    private static final byte[] SLOT = ascii("PANGROVA-META-EVENT-SLOT-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-EVENT-EFFECT-V17\0");
    private final Channel channel;
    private final ReadRoute route;

    RealtimeEventSlotClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    /** An original admission, immutable target and exactly one caller deadline. */
    public record Call(SourceCoordinatorActor actor, String fingerprint, Slot slot, Instant deadline,
                       MetaCallDeadline workflow) {
        public Call {
            if (!slot.id().equals(id(fingerprint, slot.original()))) throw invalid(ERROR);
        }
    }

    private static final int VERSION_MASK = 15;
    private static final int VARIANT_MASK = 63;

    /** Reproduce the slot identifier from the exact original sealed request. */
    public static UUID id(String fingerprint, RealtimeEventStageReceipts.Fragment fragment) {
        var identity = Sha256Digests.sha256();
        identity.update(SLOT);
        identity.update(digestBytes(fingerprint));
        var bytes = identity.digest(fragment.contentDigest());
        bytes[6] = (byte) ((bytes[6] & VERSION_MASK) | 64);
        bytes[8] = (byte) ((bytes[8] & VARIANT_MASK) | 128);
        var buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    private static byte[] template(Slot slot) {
        var digest = Sha256Digests.sha256();
        digest.update(slot.original().wire().toByteArray());
        var target = new TransferTarget(slot.target(), slot.original().contentSha256());
        return digest.digest(target.canonicalBytes(RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES));
    }

    /** Select one exact immutable target under the original dispatch. */
    public void reserve(Call call, Issued original, long term) {
        var slot = call.slot();
        original.requireFragment(slot.original());
        if (term <= 0 || !original.fingerprint().equals(call.fingerprint())
                || !slot.target().scopeSha256().equals(original.scope().namespaceId())) throw invalid(ERROR);
        var issued = original.inventory();
        var extent = issued.realtimeEventExtent();
        if (slot.target().sizeBytes() > extent.maximumBytes()) throw invalid(ERROR);
        var checkpoint = UUID.fromString(extent.checkpointId());
        if (!checkpoint.toString().equals(extent.checkpointId())) throw invalid(ERROR);
        var body = encode(out -> {
            header(out, call, RESERVE);
            text(out, issued.tenantId(), MAX_TEXT);
            text(out, original.principal(), MAX_TEXT);
            text(out, extent.stream(), MAX_TEXT);
            text(out, original.targetTableId(), MAX_TEXT);
            text(out, original.eventStoreIncarnation(), MAX_TEXT);
            out.writeLong(checkpoint.getMostSignificantBits());
            out.writeLong(checkpoint.getLeastSignificantBits());
            out.writeLong(extent.streamEpoch());
            out.writeLong(term);
            out.writeLong(extent.maximumBytes());
            out.writeLong(issued.catalogRevision());
            out.write(digestBytes(extent.acceptedMembership()));
            out.write(digestBytes(extent.acceptedManifestSha256()));
            out.write(new TransferTarget(slot.target(), slot.original().contentSha256())
                    .canonicalBytes(RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES));
            frame(out, original.seal());
            frame(out, slot.original().wire().toByteArray());
        });
        mutate(call, body, false);
    }

    public void start(Call call) {
        mutate(call, encode(out -> header(out, call, START)), true);
    }

    public void acknowledge(Call call, ExactObjectRevision revision) {
        mutate(call, evidence(call, revision, Optional.empty()), false);
    }

    public void verify(Call call, ExactObjectRevision revision, String observed) {
        if (!call.slot().original().contentSha256().equals(observed)) throw invalid(ERROR);
        mutate(call, evidence(call, revision, Optional.of(observed)), false);
    }

    private static byte[] evidence(Call call, ExactObjectRevision revision, Optional<String> observed) {
        if (!call.slot().target().acknowledged(revision.versionId()).equals(revision)) throw invalid(ERROR);
        return encode(out -> {
            header(out, call, observed.isPresent() ? VERIFY : ACK);
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(revision, call.slot().original().contentSha256()));
            if (observed.isPresent()) out.write(digestBytes(observed.orElseThrow()));
        });
    }

    private static void header(DataOutputStream out, Call call, int action) throws IOException {
        call.actor().write(out);
        out.write(digestBytes(call.fingerprint()));
        out.write(template(call.slot()));
        out.writeByte(action);
    }

    private void mutate(Call call, byte[] body, boolean start) {
        var operation = ByteString.copyFrom(hash(OPERATION, body));
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_EVENT_SLOT_VALUE,
                operation, body, call.deadline());
        var request = SourceAuthorityChecks.original(route, operation, command.intentSha256(), call.deadline())
                .setEventSlot(command.envelope()).build();
        var mutation = new SourceMutationCall<Boolean>(channel, request,
                receipt -> checked(request, receipt), reason -> {
                    throw new IllegalStateException("Event slot refused " + reason);
                }, false);
        if (!start) {
            if (mutation.mutate(call.deadline(), call.workflow())) return;
            throw new IllegalStateException("Event custody remains unconfirmed");
        }
        call.workflow().limit(call.deadline());
        try {
            var response = MetaClient.unary(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME), request,
                    MAX_FRAME, call.workflow());
            if (response.hasEntered()) {
                var permit = response.getEntered();
                if (permit.getKind() != SourceAuthorityEntered.Kind.EVENT_SLOT || !permit.hasReceipt()) {
                    throw invalid(ERROR);
                }
                checked(request, permit.getReceipt());
                call.workflow().requireLive();
                return;
            }
            if (response.hasReceipt()) {
                checked(request, response.getReceipt());
                throw new IllegalStateException("Original event PUT permission was already issued");
            }
            if (!response.hasUnavailable()
                    || SourceAuthorityChecks.requireReason(response.getUnavailable()) != Reason.UNAVAILABLE) {
                throw new IllegalStateException("Event slot START refused");
            }
        } catch (StatusRuntimeException failure) {
            if (!SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) throw failure;
        }
        // Lookup can confirm START. Replaying the immutable receipt cannot authorize new I/O.
        var statusDeadline = SourceAuthorityChecks.statusDeadline(call.deadline(), call.workflow());
        if (mutation.resolve(statusDeadline, call.workflow())) {
            throw new IllegalStateException("Original event START was committed without delivery of its PUT permit");
        }
        throw new IllegalStateException("Event slot START remains unconfirmed");
    }

    private static boolean checked(SourceAuthorityMutationRequest request, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!request.getOperationId().equals(receipt.getEventSlotSha256())) throw invalid(ERROR);
        return true;
    }

    /** Read the existing slot without issuing a new permission. */
    public Recorded retained(Call call) {
        var request = ReadRealtimeEventSlotRequest.newBuilder().setRoute(route)
                .setCoordinatorId(call.actor().coordinatorId()).setIncarnation(call.actor().coordinatorIncarnation())
                .setSealSha256(ByteString.copyFrom(digestBytes(call.fingerprint())))
                .setTemplateSha256(ByteString.copyFrom(template(call.slot())))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(call.deadline())).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadRealtimeEventSlotMethod(),
                ReadRealtimeEventSlotResponse.parser(), MAX_FRAME);
        call.workflow().limit(call.deadline());
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, call.workflow());
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Event slot observation refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        var id = call.slot().id();
        var expected = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits());
        if (!response.hasObservation() || !row.getSelection().equals(request)
                || !Arrays.equals(row.getReservation().toByteArray(), expected.array())) throw invalid(ERROR);
        var observed = ReadObservationChecks.requireReadCut(route, row.getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), call.deadline());
        call.workflow().limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(),
                call.deadline(), ERROR));
        var revision = row.hasVersionId()
                ? Optional.of(call.slot().target().acknowledged(row.getVersionId()))
                : Optional.<ExactObjectRevision>empty();
        return new Recorded(call.slot(), CatalogWriteObjectState.valueOf(row.getPhase().name()), revision);
    }
}
