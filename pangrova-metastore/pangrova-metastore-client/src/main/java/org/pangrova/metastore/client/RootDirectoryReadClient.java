package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteRequest;
import org.pangrova.protocol.meta.v1.ResolveScopeRouteResponse;
import org.pangrova.protocol.meta.v1.RootDirectoryReadServiceGrpc;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Current root scope observation on the sole already selected mTLS endpoint. It grants no dispatch or mutation. */
final class RootDirectoryReadClient {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final int MAX_FRAME = 32 * 1024;
    private static final MethodDescriptor<ResolveScopeRouteRequest, ResolveScopeRouteResponse> RESOLVE =
            MetaWireCodec.boundedResponse(RootDirectoryReadServiceGrpc.getResolveScopeRouteMethod(),
                    ResolveScopeRouteResponse.parser(), MAX_FRAME);

    private final Channel channel;

    RootDirectoryReadClient(Channel channel) {
        this.channel = Objects.requireNonNull(channel);
    }

    MetaRoute resolve(MetaRoute root, ByteString scope, Instant absoluteDeadline) {
        ReadRoute rootWire = MetaWireCodec.encodeRoute(root);
        require(ROOT_SCOPE.equals(rootWire.getScopeId()), "Not the selected canonical root directory");
        WorkerRegistryIntentCodec.requireOpaque(scope);
        var request = ResolveScopeRouteRequest.newBuilder().setRootRoute(rootWire).setScopeId(scope)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline)).build();
        var deadline = MetaCallDeadline.start(absoluteDeadline, Duration.ofSeconds(10));
        var response = ClientCalls.blockingUnaryCall(channel, RESOLVE, CallOptions.DEFAULT.withDeadlineAfter(
                deadline.remainingNanos(), TimeUnit.NANOSECONDS), request);
        deadline.requireLive();
        if (response.hasUnavailable()) {
            org.pangrova.protocol.meta.v1.WorkerUnavailable.Reason reason;
            try {
                reason = MetaReasonChecks.workerUnavailable(response.getUnavailable(),
                        "Unknown root directory unavailability");
            } catch (IllegalArgumentException malformed) {
                throw invalid(malformed.getMessage());
            }
            throw Status.UNAVAILABLE.withDescription("Current exact scope unavailable: " + reason)
                    .asRuntimeException();
        }
        if (!response.hasRoute()) throw invalid("Missing typed root directory result");
        var selected = response.getRoute();
        try {
            require(selected.hasRoute() && selected.hasRootApplied() && selected.hasGroupMembership()
                    && selected.hasObservedAt() && selected.hasExpiresAt(), "Incomplete current route observation");
            var wire = selected.getRoute();
            require(wire.getClusterIncarnation().equals(rootWire.getClusterIncarnation())
                    && wire.getScopeId().equals(scope), "Foreign current route cluster or scope");
            MetaWireCodec.requireLog(selected.getRootApplied());
            MetaWireCodec.requireLog(selected.getGroupMembership());
            require(selected.getRootApplied().getIndex() != 0
                    && MetaWireCodec.covers(selected.getGroupMembership(), selected.getRootApplied())
                    && wire.hasDirectoryRevision() && wire.getDirectoryRevision() != 0
                    && Long.compareUnsigned(wire.getDirectoryRevision(), selected.getRootApplied().getIndex()) <= 0
                    && wire.hasOwnerEpoch() && wire.getOwnerEpoch() != 0
                    && wire.hasAuthorityEpoch() && wire.getAuthorityEpoch() != 0, "Invalid current route cut");
            var observed = MetaWireCodec.decodeInstant(selected.getObservedAt());
            var expires = MetaWireCodec.decodeInstant(selected.getExpiresAt());
            var now = Instant.now();
            require(!observed.isAfter(now) && observed.isBefore(expires) && now.isBefore(expires)
                    && !expires.isAfter(absoluteDeadline), "Expired or future root route cut");
            // A legitimate future independent group cannot be followed without
            // the actual separately qualified group endpoint + peer certificate.
            if (!wire.getGroupId().equals(rootWire.getGroupId())) {
                throw Status.UNAVAILABLE.withDescription("Current scope is outside the pinned root group")
                        .asRuntimeException();
            }
            var result = new MetaRoute(wire.getClusterIncarnation().toByteArray(), wire.getGroupId().toByteArray(),
                    wire.getScopeId().toByteArray(), wire.getOwnerEpoch(), wire.getDirectoryRevision(),
                    wire.getAuthorityEpoch());
            deadline.requireLive();
            require(Instant.now().isBefore(expires), "Root route cut expired before publication");
            return result;
        } catch (IllegalArgumentException malformed) {
            throw invalid(malformed.getMessage());
        }
    }

    private static StatusRuntimeException invalid(String reason) {
        return Status.DATA_LOSS.withDescription(reason).asRuntimeException();
    }
}
