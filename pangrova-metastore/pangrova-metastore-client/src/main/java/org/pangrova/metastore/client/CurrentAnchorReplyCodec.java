package org.pangrova.metastore.client;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CurrentAnchorObservation;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

/** Single strict Java conversion from the qualified Meta response to original owner value. */
final class CurrentAnchorReplyCodec {
    private static final int MAX_ID_UTF8_BYTES = 4096;
    private static final int MAX_EXECUTION_ID_CHARACTERS = 128;
    private static final int MAX_OWNER_ID_CHARACTERS = 128;
    private static final int MAX_INCARNATION_CHARACTERS = 64;

    private CurrentAnchorReplyCodec() {}

    static ReadCurrentExecutionAnchorRequest request(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        requireId(executionId, MAX_EXECUTION_ID_CHARACTERS);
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

    private static void requireId(String id, int maxCharacters) {
        if (id.isBlank() || id.indexOf(0) >= 0 || id.codePointCount(0, id.length()) > maxCharacters
                || !StandardCharsets.UTF_8.newEncoder().canEncode(id)
                || id.getBytes(StandardCharsets.UTF_8).length > MAX_ID_UTF8_BYTES) {
            throw new IllegalArgumentException("Invalid original identifier");
        }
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
                requireId(live.getOwnerId(), MAX_OWNER_ID_CHARACTERS);
                requireId(live.getOwnerIncarnation(), MAX_INCARNATION_CHARACTERS);
                ExecutionAnchor anchor = new ExecutionAnchor(live.getExecutionId(), live.getOwnerId(),
                        live.getOwnerIncarnation(), live.getFencingToken(),
                        MetaWireCodec.decodeInstant(live.getAcquiredAt()), MetaWireCodec.decodeInstant(live.getExpiresAt()));
                if (anchor.acquiredAt().isAfter(observedAt) || !anchor.expiresAt().isAfter(observedAt)) {
                    throw new IllegalStateException("Meta observation cannot contain a non-live anchor");
                }
                yield Optional.of(anchor);
            }
            case VALUE_NOT_SET -> throw new IllegalStateException("Missing Meta anchor observation");
        };
    }
}
