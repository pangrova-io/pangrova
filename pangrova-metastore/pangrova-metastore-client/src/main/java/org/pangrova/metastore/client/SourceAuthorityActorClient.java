package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/** Current TLS self identity on the original selected source channel; never a mutation grant. */
@Internal
public final class SourceAuthorityActorClient {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final int MAX_FRAME = 16 * 1024;
    private static final MethodDescriptor<ReadCurrentSourceActorRequest, ReadCurrentSourceActorResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadCurrentSourceActorMethod(),
                    ReadCurrentSourceActorResponse.parser(), MAX_FRAME);

    private SourceAuthorityActorClient() {}

    /** Private mint: a verified response from the same live TLS channel and source route. */
    public static final class VerifiedCurrentActor {
        private final Channel channel;
        private final CurrentSourceActorObservation selected;
        private final MetaCallDeadline workflow;
        private final ReadObservationChecks.ProofExpiry expires;
        private final String certificate;

        private VerifiedCurrentActor(Channel channel, CurrentSourceActorObservation selected,
                MetaCallDeadline workflow, ReadObservationChecks.ProofExpiry expires, String certificate) {
            this.channel = channel;
            this.selected = selected;
            this.workflow = workflow;
            this.expires = expires;
            this.certificate = certificate;
        }

        void require(Channel expectedChannel, ReadRoute route, RootEnrollmentRole role,
                MetaCallDeadline expectedWorkflow) {
            if (channel != expectedChannel || workflow != expectedWorkflow || !selected.getRoute().equals(route)
                    || selected.getRole() != role || !expires.live(Instant.now(), System.nanoTime())) {
                throw Status.PERMISSION_DENIED.withDescription("Current source actor proof is unavailable")
                        .asRuntimeException();
            }
            workflow.requireLive();
        }

        void requireSameActor(CurrentSourceActorObservation other) {
            if (!selected.getRoute().equals(other.getRoute()) || !selected.getRootRoute().equals(other.getRootRoute())
                    || !selected.getRegistryRoute().equals(other.getRegistryRoute())
                    || selected.getRole() != other.getRole()
                    || !selected.getCertificateSha256().equals(other.getCertificateSha256())
                    || selected.getEnrollmentRevision() != other.getEnrollmentRevision()
                    || !selected.getEnrollmentSha256().equals(other.getEnrollmentSha256())
                    || !selected.getPermanentProcessSha256().equals(other.getPermanentProcessSha256())) {
                throw SourceAuthorityChecks.invalid("Changed original selected actor");
            }
        }

        String certificate() { return certificate; }
        long enrollmentRevision() { return selected.getEnrollmentRevision(); }
    }

    static VerifiedCurrentActor read(Channel channel, ReadRoute route, RootEnrollmentRole role, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        long started = System.nanoTime();
        var request = ReadCurrentSourceActorRequest.newBuilder().setRoute(route).setExpectedRole(role)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = ClientCalls.blockingUnaryCall(channel, READ,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        return verifyCurrentActor(channel, route, role, response, deadline, workflow, started);
    }

    static VerifiedCurrentActor verifyCurrentActor(Channel channel, ReadRoute route, RootEnrollmentRole role,
            ReadCurrentSourceActorResponse response, Instant deadline, MetaCallDeadline workflow, long started) {
        workflow.requireLive();
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            var status = switch (reason) {
                case PERMISSION_DENIED -> Status.PERMISSION_DENIED;
                case DEADLINE -> Status.DEADLINE_EXCEEDED;
                case CAPACITY -> Status.RESOURCE_EXHAUSTED;
                case CONFLICT -> Status.ABORTED;
                case UNSUPPORTED -> Status.UNIMPLEMENTED;
                case CLOCK_REGRESSION, STALE_ROUTE, STALE_PUBLICATION_EPOCH -> Status.FAILED_PRECONDITION;
                case NO_QUORUM, ARCHIVE_UNAVAILABLE, UNAVAILABLE -> Status.UNAVAILABLE;
                case REASON_UNSPECIFIED, UNRECOGNIZED, SQL_SESSION_ACTIVE_QUOTA ->
                    throw SourceAuthorityChecks.invalid("Unknown actor response");
            };
            throw status.withDescription("Current actor unavailable: " + reason).asRuntimeException();
        }
        if (!response.hasObservation()) {
            throw SourceAuthorityChecks.invalid("Missing current actor result");
        }
        var selected = response.getObservation();
        if (!selected.hasRoute() || !selected.hasRootRoute() || !selected.hasRegistryRoute()
                || !selected.hasApplied() || !selected.hasObservedAt() || !selected.hasExpiresAt()
                || selected.getRole() != role || !selected.getRegistryRoute().equals(route)
                || !rootMatches(route, selected.getRootRoute())) {
            throw SourceAuthorityChecks.invalid("Wrong selected source self identity");
        }
        Instant observed = ReadObservationChecks.requireCut(route, selected.getRoute(), selected.getApplied(),
                selected.hasEnrollmentRevision(), selected.getEnrollmentRevision(), selected.getObservedAt(), deadline);
        Instant expires = ReadObservationChecks.requireExpiry(observed, selected.getExpiresAt(), deadline,
                "Wrong selected source actor proof lifetime");
        if (Long.compareUnsigned(selected.getApplied().getIndex(), selected.getRootRoute().getDirectoryRevision()) < 0
                || selected.getEnrollmentRevision() <= 0) {
            throw SourceAuthorityChecks.invalid("Wrong selected source actor proof lifetime");
        }
        String certificate = SourceAuthorityChecks.digest(selected.getCertificateSha256());
        SourceAuthorityChecks.digest(selected.getEnrollmentSha256());
        SourceAuthorityChecks.digest(selected.getPermanentProcessSha256());
        var expiry = ReadObservationChecks.ProofExpiry.from(started, observed, expires, Instant.now(),
                workflow.remainingNanos());
        if (!expiry.live(Instant.now(), System.nanoTime())) {
            throw SourceAuthorityChecks.invalid("Selected source actor proof expired during read");
        }
        return new VerifiedCurrentActor(channel, selected, workflow, expiry, certificate);
    }

    private static boolean rootMatches(ReadRoute source, ReadRoute root) {
        return root.getScopeId().equals(ROOT_SCOPE)
                && root.getClusterIncarnation().equals(source.getClusterIncarnation())
                && root.getGroupId().equals(source.getGroupId())
                && root.hasOwnerEpoch() && root.getOwnerEpoch() != 0
                && root.hasDirectoryRevision() && root.getDirectoryRevision() != 0
                && root.hasAuthorityEpoch() && root.getAuthorityEpoch() != 0;
    }
}
