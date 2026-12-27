package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineResponse;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Bounded complete selected catalog roster collection, never a live requery or a local readiness grant. */
@Internal
public final class CoordinatorCatalogBaselineClient {
    private static final ByteString CATALOG_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    static final Duration WORKFLOW_CAP = Duration.ofSeconds(60);
    private static final MethodDescriptor<ReadCoordinatorCatalogBaselineRequest, ReadCoordinatorCatalogBaselineResponse>
            READ = MetaWireCodec.boundedResponse(
                    CoordinatorMembershipServiceGrpc.getReadCoordinatorCatalogBaselineMethod(),
                    ReadCoordinatorCatalogBaselineResponse.parser(), RegistryClient.MAX_CHANNEL_MESSAGE_BYTES);
    private final Channel channel;
    private final MetaRoute registry;

    CoordinatorCatalogBaselineClient(Channel channel, MetaRoute registry) {
        this.channel = Objects.requireNonNull(channel);
        this.registry = Objects.requireNonNull(registry);
    }

    /** The complete roster cap bounds both storage bytes and retained protobuf record bytes. */
    public record Limits(int maxPageRecords, int maxPageBytes, int maximumRecords, long maximumBytes) {
        public Limits {
            RegistryReplyCodec.requirePageLimits(maxPageRecords, maxPageBytes);
            require(maximumRecords > 0 && maximumBytes > 0, "Missing complete catalog roster bounds");
        }
    }

    /** Collect the exact fixed roster using the original complete selected cut. */
    public VerifiedCoordinatorCatalogBaseline read(CoordinatorMembershipReceipt member, Limits limits,
            Instant absoluteDeadline) {
        Objects.requireNonNull(limits);
        CoordinatorMembershipIntentCodec.requireFence(member.getFence());
        require(member.hasRegistrationRevision() && member.getRegistrationRevision() != 0,
                "Missing current Coordinator registration revision");
        CoordinatorMembershipIntentCodec.nonzeroDigest(member.getRegistrationSha256());
        var deadline = MetaCallDeadline.start(absoluteDeadline, WORKFLOW_CAP);
        var base = ReadCoordinatorCatalogBaselineRequest.newBuilder()
                .setRegistryRoute(MetaWireCodec.encodeRoute(registry))
                .setExpected(member.getFence()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(absoluteDeadline))
                .setMaxPageRecords(limits.maxPageRecords()).setMaxResponseBytes(limits.maxPageBytes()).build();
        var request = base.toBuilder().setFresh(StartWorkerList.getDefaultInstance()).build();
        var roster = new VerifiedCoordinatorCatalogBaseline.Roster(
                limits.maximumRecords(), limits.maximumBytes());
        WorkerReadCut cut = null;
        ByteString previousToken = null;
        while (true) {
            deadline.requireLive();
            long remaining = Math.min(deadline.remainingNanos(), TimeUnit.SECONDS.toNanos(5));
            var response = ClientCalls.blockingUnaryCall(channel, READ, CallOptions.DEFAULT.withDeadlineAfter(
                    remaining, TimeUnit.NANOSECONDS), request);
            deadline.requireLive();
            try {
                if (response.hasUnavailable()) {
                    MetaReasonChecks.workerUnavailable(response.getUnavailable(),
                            "Unknown catalog baseline unavailable result");
                    throw Status.UNAVAILABLE.withDescription("Current catalog baseline unavailable")
                            .asRuntimeException();
                }
                if (response.hasResyncRequired()) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("Current catalog baseline requires a new fixed cut")
                            .asRuntimeException();
                }
                require(response.hasPage() && response.getSerializedSize() <= limits.maxPageBytes(),
                        "Missing or oversized catalog baseline page");
                var page = response.getPage();
                require(page.hasCut() && page.getCatalogsCount() <= limits.maxPageRecords(),
                        "Missing or oversized catalog roster page");
                if (cut == null) {
                    cut = page.getCut();
                    Instant expires = requireCut(base.getRegistryRoute(), cut, absoluteDeadline);
                    deadline.limit(expires);
                } else {
                    require(cut.equals(page.getCut()), "Catalog baseline fixed cut changed");
                }
                deadline.requireLive();
                for (var record : page.getCatalogsList()) roster.add(record, cut);
                switch (page.getContinuationCase()) {
                    case NEXT_PAGE_TOKEN -> {
                        var token = page.getNextPageToken();
                        RegistryReplyCodec.requireToken(token);
                        require(page.getCatalogsCount() > 0 && !token.equals(previousToken),
                                "Catalog baseline continuation made no progress");
                        previousToken = token;
                        request = base.toBuilder().setPageToken(token).build();
                    }
                    case COMPLETE -> {
                        var complete = page.getComplete();
                        requireComplete(complete, cut, member, roster);
                        var verified = new VerifiedCoordinatorCatalogBaseline(cut, roster, complete, deadline);
                        verified.requireLive();
                        return verified;
                    }
                    default -> throw new IllegalArgumentException("Missing exact catalog baseline completion");
                }
            } catch (IllegalArgumentException malformed) {
                throw Status.DATA_LOSS.withDescription("Invalid exact catalog baseline").withCause(malformed)
                        .asRuntimeException();
            }
        }
    }

    static Instant requireCut(org.pangrova.protocol.meta.v1.ReadRoute registryRoute, WorkerReadCut cut,
            Instant absoluteDeadline) {
        require(cut.hasRoute() && cut.getRoute().getScopeId().equals(CATALOG_SCOPE)
                && cut.getRoute().getClusterIncarnation().equals(registryRoute.getClusterIncarnation())
                && cut.getRoute().getGroupId().equals(registryRoute.getGroupId())
                && cut.hasGeneration() && cut.getGeneration() != 0 && cut.hasActivationVersion()
                && cut.getActivationVersion() != 0 && cut.hasApplied()
                && cut.getRoute().hasDirectoryRevision() && cut.getRoute().getDirectoryRevision() != 0
                && cut.getRoute().hasAuthorityEpoch() && cut.getRoute().getAuthorityEpoch() != 0
                && cut.getRoute().hasOwnerEpoch() && cut.getRoute().getOwnerEpoch() != 0,
                "Wrong catalog baseline scope or activation");
        MetaWireCodec.requireLog(cut.getApplied());
        require(cut.getApplied().getIndex() != 0 && Long.compareUnsigned(cut.getRoute().getDirectoryRevision(),
                cut.getApplied().getIndex()) <= 0, "Catalog route revision exceeds selected applied log");
        Instant observed = MetaWireCodec.decodeInstant(cut.getObservedAt());
        Instant expires = MetaWireCodec.decodeInstant(cut.getExpiresAt());
        Instant now = Instant.now();
        require(!observed.isAfter(now) && observed.isBefore(expires) && now.isBefore(expires)
                && !expires.isAfter(absoluteDeadline), "Expired or future catalog baseline cut");
        return expires;
    }

    private static void requireComplete(CoordinatorCatalogBaselineComplete complete, WorkerReadCut cut,
            CoordinatorMembershipReceipt member, VerifiedCoordinatorCatalogBaseline.Roster roster) {
        require(complete.hasBaseline(), "Missing complete catalog baseline");
        RegistryReplyCodec.requireToken(complete.getCompletedSeal());
        var baseline = complete.getBaseline();
        CoordinatorMembershipIntentCodec.requireBaseline(baseline);
        require(baseline.getCatalogRoute().equals(cut.getRoute()) && baseline.getApplied().equals(cut.getApplied())
                && baseline.getGeneration() == cut.getGeneration()
                && baseline.getActivationVersion() == cut.getActivationVersion()
                && baseline.getRegistrationRevision() == member.getRegistrationRevision()
                && CoordinatorMembershipIntentCodec.digestEquals(baseline.getRegistrationSha256(),
                member.getRegistrationSha256()) && baseline.getCatalogCount() == roster.size()
                && CoordinatorMembershipIntentCodec.digestEquals(baseline.getCatalogRosterSha256(), roster.finish()),
                "Complete catalog roster, registration or fixed cut differs");
    }
}
