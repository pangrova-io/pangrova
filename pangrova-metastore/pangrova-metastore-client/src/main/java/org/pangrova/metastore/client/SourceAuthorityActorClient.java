package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/** Current TLS self identity on the original selected source channel; never a mutation grant. */
@Internal
public final class SourceAuthorityActorClient {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final int MAX_FRAME = 16 * 1024;
    private static final MethodDescriptor<ReadCurrentSourceActorRequest, ReadCurrentSourceActorResponse> READ =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getReadCurrentSourceActorMethod(),
                    ReadCurrentSourceActorResponse.parser(), MAX_FRAME);

    private SourceAuthorityActorClient() {}

    /** Private mint: a verified response from the same live TLS channel and source route. */
    public static final class VerifiedCurrentActor {
        private final Channel channel;
        private final CurrentSourceActorObservation selected;
        private final MetaCallDeadline workflow;
        private final ActorProofExpiry expires;
        private final String certificate;

        private VerifiedCurrentActor(Channel channel, CurrentSourceActorObservation selected,
                MetaCallDeadline workflow, ActorProofExpiry expires, String certificate) {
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
                .setAbsoluteDeadline(AnchorInstant.newBuilder().setEpochSecond(deadline.getEpochSecond())
                        .setNano(deadline.getNano())).build();
        var response = ClientCalls.blockingUnaryCall(channel, READ,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        if (!response.hasObservation()) {
            throw Status.PERMISSION_DENIED.withDescription("Current source actor is not admitted")
                    .asRuntimeException();
        }
        return verifyCurrentObservation(channel, route, role, response.getObservation(), deadline, workflow, started);
    }

    static VerifiedCurrentActor verifyCurrentObservation(Channel channel, ReadRoute route, RootEnrollmentRole role,
            CurrentSourceActorObservation selected, Instant deadline, MetaCallDeadline workflow, long started) {
        if (!selected.hasRoute() || !selected.hasRootRoute() || !selected.hasRegistryRoute()
                || !selected.hasApplied() || !selected.hasObservedAt() || !selected.hasExpiresAt()
                || selected.getRole() != role || !selected.getRegistryRoute().equals(route)
                || !rootMatches(route, selected.getRootRoute())) {
            throw SourceAuthorityChecks.invalid("Wrong selected source self identity");
        }
        Instant observed = SourceAuthorityChecks.requireCut(route, selected.getRoute(), selected.getApplied(),
                selected.hasEnrollmentRevision(), selected.getEnrollmentRevision(), selected.getObservedAt(), deadline);
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(selected.getExpiresAt());
        if (Long.compareUnsigned(selected.getApplied().getIndex(), selected.getRootRoute().getDirectoryRevision()) < 0
                || selected.getEnrollmentRevision() <= 0 || !observed.isBefore(expires)
                || expires.isAfter(deadline) || expires.isAfter(observed.plusSeconds(5))
                || !Instant.now().isBefore(expires)) {
            throw SourceAuthorityChecks.invalid("Wrong selected source actor proof lifetime");
        }
        String certificate = SourceAuthorityChecks.digest(selected.getCertificateSha256());
        SourceAuthorityChecks.digest(selected.getEnrollmentSha256());
        SourceAuthorityChecks.digest(selected.getPermanentProcessSha256());
        long now = System.nanoTime();
        var expiry = ActorProofExpiry.from(started, observed, expires, Instant.now(), workflow.remainingNanos());
        if (!expiry.live(Instant.now(), now)) {
            throw SourceAuthorityChecks.invalid("Selected source actor proof expired during read");
        }
        return new VerifiedCurrentActor(channel, selected, workflow, expiry, certificate);
    }

    /** A short proof-local monotonic bound cannot extend or replace the original workflow deadline. */
    record ActorProofExpiry(long readStarted, long budgetNanos, Instant wallExpiry) {
        static ActorProofExpiry from(long started, Instant observed, Instant expires, Instant now,
                long workflowRemaining) {
            long bound = Math.min(Duration.between(observed, expires).toNanos(),
                    Duration.between(now, expires).toNanos());
            return new ActorProofExpiry(started, Math.min(bound, workflowRemaining), expires);
        }

        boolean live(Instant now, long monotonicNow) {
            long elapsed = monotonicNow - readStarted;
            return elapsed >= 0 && elapsed < budgetNanos && now.isBefore(wallExpiry);
        }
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
