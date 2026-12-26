package org.pangrova.metastore.client;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentAnchorObservation;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

/** Single bounded Java conversion from the qualified Meta response to original owner value. */
final class CurrentAnchorReplyCodec {
    private CurrentAnchorReplyCodec() {}

    static ReadCurrentExecutionAnchorRequest request(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        AnchorIdentity.requireId(executionId);
        var builder = ReadCurrentExecutionAnchorRequest.newBuilder()
                .setRoute(MetaWireCodec.encodeRoute(route))
                .setExecutionId(executionId)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        if (minimumRevision.isPresent()) {
            if (minimumRevision.getAsLong() == 0) {
                throw new IllegalArgumentException("A prior verified revision must be nonzero");
            }
            builder.setMinimumAppliedRevision(minimumRevision.getAsLong());
        }
        return builder.build();
    }

    static final int MAX_WIRE_BYTES = 16_384;

    static ReadCurrentExecutionAnchorResponse parseCanonical(byte[] wire) {
        return MetaWireCodec.parseCanonical(wire, ReadCurrentExecutionAnchorResponse.parser(), MAX_WIRE_BYTES);
    }

    static Optional<ExecutionAnchor> decode(
            ReadCurrentExecutionAnchorRequest request, ReadCurrentExecutionAnchorResponse response) {
        if (response.getResultCase() != ReadCurrentExecutionAnchorResponse.ResultCase.OBSERVATION) {
            throw new IllegalStateException("Meta anchor authority unavailable");
        }
        CurrentAnchorObservation observation = response.getObservation();
        if (!observation.hasRoute() || !observation.getRoute().equals(request.getRoute())
                || !observation.getExecutionId().equals(request.getExecutionId())
                || !observation.hasAppliedRevision() || observation.getAppliedRevision() == 0
                || (request.hasMinimumAppliedRevision()
                && Long.compareUnsigned(observation.getAppliedRevision(), request.getMinimumAppliedRevision()) < 0)
                || !observation.hasObservedAt()) {
            throw new IllegalStateException("Meta observation does not match the exact request");
        }
        Instant observedAt = MetaWireCodec.decodeInstant(observation.getObservedAt());
        if (!observedAt.isBefore(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
            throw new IllegalStateException("Meta observation exceeded the request deadline");
        }
        return switch (observation.getValueCase()) {
            case ABSENT -> Optional.empty();
            case LIVE -> {
                CurrentExecutionAnchor live = observation.getLive();
                if (!live.getExecutionId().equals(request.getExecutionId()) || !live.hasFencingToken()
                        || !live.hasAcquiredAt() || !live.hasExpiresAt()) {
                    throw new IllegalStateException("Meta live anchor does not match the exact request");
                }
                AnchorIdentity.requireProcess(live.getOwnerId(), live.getOwnerIncarnation());
                ExecutionAnchor anchor = new ExecutionAnchor(live.getExecutionId(), live.getOwnerId(),
                        live.getOwnerIncarnation(), live.getFencingToken(),
                        MetaWireCodec.decodeInstant(live.getAcquiredAt()),
                        MetaWireCodec.decodeInstant(live.getExpiresAt()));
                if (anchor.acquiredAt().isAfter(observedAt) || !anchor.expiresAt().isAfter(observedAt)) {
                    throw new IllegalStateException("Meta observation cannot contain a non-live anchor");
                }
                yield Optional.of(anchor);
            }
            case VALUE_NOT_SET -> throw new IllegalStateException("Missing Meta anchor observation");
        };
    }
}
