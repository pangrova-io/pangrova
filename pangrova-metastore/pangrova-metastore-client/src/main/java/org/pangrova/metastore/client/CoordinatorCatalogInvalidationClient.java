package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogInvalidationResponse;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Read the same current member's original dense catalog journal, no guessed cursor or skipped events. */
final class CoordinatorCatalogInvalidationClient {
    private static final MethodDescriptor<ReadCoordinatorCatalogInvalidationRequest,
            ReadCoordinatorCatalogInvalidationResponse> READ = MetaWireCodec.boundedResponse(
            CoordinatorMembershipServiceGrpc.getReadCoordinatorCatalogInvalidationMethod(),
            ReadCoordinatorCatalogInvalidationResponse.parser(), RegistryClient.MAX_CHANNEL_MESSAGE_BYTES);
    private static final byte[] DOMAIN =
            "PANGROVA-META-CATALOG-INVALIDATION-INTERVAL-V1\0".getBytes(StandardCharsets.US_ASCII);
    private final Channel channel;
    private final MetaRoute route;

    CoordinatorCatalogInvalidationClient(Channel channel, MetaRoute route) {
        this.channel = channel;
        this.route = route;
    }

    VerifiedCoordinatorCatalogInvalidation read(CoordinatorMembershipReceipt member,
            Optional<WorkerWatchPosition> previous, int maximumBytes, Instant absoluteDeadline) {
        RegistryReplyCodec.requirePageLimits(128, maximumBytes);
        var deadline = MetaCallDeadline.start(absoluteDeadline, CoordinatorCatalogBaselineClient.WORKFLOW_CAP);
        var request = ReadCoordinatorCatalogInvalidationRequest.newBuilder()
                .setRegistryRoute(MetaWireCodec.encodeRoute(route)).setExpected(member.getFence())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline))
                .setMaxResponseBytes(maximumBytes).build();
        var response = ClientCalls.blockingUnaryCall(channel, READ, CallOptions.DEFAULT.withDeadlineAfter(
                Math.min(deadline.remainingNanos(), TimeUnit.SECONDS.toNanos(5)), TimeUnit.NANOSECONDS), request);
        deadline.requireLive();
        if (response.hasUnavailable()) {
            try {
                MetaReasonChecks.workerUnavailable(response.getUnavailable(),
                        "Unknown catalog interval unavailable reason");
            } catch (IllegalArgumentException malformed) {
                throw Status.DATA_LOSS.withDescription(malformed.getMessage()).withCause(malformed)
                        .asRuntimeException();
            }
            throw Status.UNAVAILABLE.withDescription("Catalog interval unavailable").asRuntimeException();
        }
        if (response.hasResyncRequired()) {
            throw Status.FAILED_PRECONDITION.withDescription("Catalog journal requires full resync")
                    .asRuntimeException();
        }
        try {
            require(response.hasPage() && response.getSerializedSize() <= maximumBytes, "Invalid interval page");
            var page = response.getPage();
            require(page.hasCut() && page.hasProgress(), "Missing exact interval cut/progress");
            var cut = page.getCut();
            var expires = CoordinatorCatalogBaselineClient.requireCut(
                    request.getRegistryRoute(), cut, absoluteDeadline);
            deadline.limit(expires);
            var proof = page.getProgress();
            CoordinatorMembershipIntentCodec.requireProgress(proof);
            RegistryReplyCodec.requireToken(page.getCompletedSeal());
            require(proof.getCatalogRoute().equals(cut.getRoute()) && proof.getApplied().equals(cut.getApplied())
                    && proof.getGeneration() == cut.getGeneration()
                    && proof.getActivationVersion() == cut.getActivationVersion()
                    && proof.getRegistrationRevision() == member.getRegistrationRevision()
                    && CoordinatorMembershipIntentCodec.digestEquals(proof.getRegistrationSha256(),
                            member.getRegistrationSha256())
                    && proof.hasFrom() == previous.isPresent()
                    && previous.map(proof.getFrom()::equals).orElse(true)
                    && proof.getEventCount() == page.getEventsCount(), "Different exact catalog interval");
            var digest = Sha256Digests.sha256();
            digest.update(DOMAIN);
            WorkerWatchPosition position = previous.orElse(null);
            var finalEvents = new HashMap<String, CoordinatorCatalogInvalidationRecord>();
            for (var event : page.getEventsList()) {
                CatalogEventVerifier.verify(event);
                var next = event.getPosition();
                RegistryReplyCodec.requirePosition(next);
                long expected = position == null ? 1 : Math.incrementExact(position.getSequence());
                require(next.getSequence() == expected
                        && MetaWireCodec.covers(next.getProducingLog(), cut.getApplied())
                        && (position == null || MetaWireCodec.covers(
                                position.getProducingLog(), next.getProducingLog())
                                && Long.compareUnsigned(next.getProducingLog().getIndex(),
                                        position.getProducingLog().getIndex()) > 0),
                        "Noncontiguous catalog event");
                var raw = event.getCanonicalEvent();
                digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(raw.size()).array());
                for (var buffer : raw.asReadOnlyByteBufferList()) digest.update(buffer);
                position = next;
                finalEvents.put(event.getCatalogName(), event);
            }
            digest.update(ByteBuffer.allocate(Short.BYTES).putShort((short) page.getEventsCount()).array());
            require(proof.hasTo() == (position != null) && (position == null || proof.getTo().equals(position))
                    && CoordinatorMembershipIntentCodec.digestEquals(proof.getEventsSha256(),
                            ByteString.copyFrom(digest.digest())),
                    "Different exact catalog event digest or endpoint");
            ByteString previousName = null;
            for (var affected : page.getAffectedCatalogsList()) {
                var latest = finalEvents.remove(affected.getCatalogName());
                var name = ByteString.copyFromUtf8(affected.getCatalogName());
                var verified = CatalogCellVerifier.verify(affected);
                require(latest != null && affected.getCatalogIncarnation().equals(latest.getCatalogIncarnation())
                        && affected.getDescriptorRevision() == latest.getDescriptorRevision()
                        && CoordinatorMembershipIntentCodec.digestEquals(affected.getDescriptorSha256(),
                                latest.getDescriptorSha256())
                        && Long.compareUnsigned(verified.recordRevision(), cut.getApplied().getIndex()) <= 0
                        && (previousName == null || ByteString.unsignedLexicographicalComparator()
                                .compare(previousName, name) < 0), "Wrong affected Current catalog cell");
                previousName = name;
            }
            require(finalEvents.isEmpty(), "Missing affected Current catalog cell; full resync required");
            deadline.requireLive();
            return new VerifiedCoordinatorCatalogInvalidation(page, deadline, 0);
        } catch (IllegalArgumentException | ArithmeticException malformed) {
            throw Status.DATA_LOSS.withDescription("Invalid exact catalog event interval")
                    .withCause(malformed).asRuntimeException();
        }
    }
}
