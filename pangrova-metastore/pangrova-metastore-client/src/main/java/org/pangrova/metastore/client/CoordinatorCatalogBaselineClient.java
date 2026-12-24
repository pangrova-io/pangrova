package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineRequest;
import org.pangrova.protocol.meta.v1.ReadCoordinatorCatalogBaselineResponse;
import org.pangrova.protocol.meta.v1.StartWorkerList;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Bounded complete selected catalog roster collection, never a live requery or a local readiness grant. */
@Internal
public final class CoordinatorCatalogBaselineClient {
    private static final ByteString CATALOG_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final byte[] ROSTER_DOMAIN =
            "PANGROVA-META-CURRENT-CATALOG-ROSTER-V1\0".getBytes(StandardCharsets.US_ASCII);
    static final Duration WORKFLOW_CAP = Duration.ofSeconds(60);
    private static final int MAX_RELATIVE_KEY_BYTES = 4096;
    private static final int MAX_CELL_BYTES = 64 * 1024 + 24 + 32;
    private static final int GENERATION_PREFIX_BYTES = 9;
    private static final MethodDescriptor<ReadCoordinatorCatalogBaselineRequest, ReadCoordinatorCatalogBaselineResponse>
            READ = MetaWireCodec.strict(CoordinatorMembershipServiceGrpc.getReadCoordinatorCatalogBaselineMethod(),
                    ReadCoordinatorCatalogBaselineResponse.parser(), RegistryClient.MAX_CHANNEL_MESSAGE_BYTES);
    private final Channel channel;
    private final MetaRoute registry;

    CoordinatorCatalogBaselineClient(Channel channel, MetaRoute registry) {
        this.channel = Objects.requireNonNull(channel);
        this.registry = Objects.requireNonNull(registry);
    }

    /** Physical client caps may not weaken the actual committed source policy. */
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
                .setRegistryRoute(CurrentAnchorReplyCodec.encodeRoute(registry))
                .setExpected(member.getFence()).setAbsoluteDeadline(AnchorInstant.newBuilder()
                        .setEpochSecond(absoluteDeadline.getEpochSecond()).setNano(absoluteDeadline.getNano()))
                .setMaxPageRecords(limits.maxPageRecords()).setMaxResponseBytes(limits.maxPageBytes()).build();
        var request = base.toBuilder().setFresh(StartWorkerList.getDefaultInstance()).build();
        var roster = new RosterAccumulator(limits);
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
                    int reason = response.getUnavailable().getReasonValue();
                    require(reason > 0 && reason <= 6, "Unknown catalog baseline unavailable result");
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
                        deadline.requireLive();
                        deadline.requireLive();
                        return new VerifiedCoordinatorCatalogBaseline(cut, roster.records, complete, deadline);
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
        RegistryReplyCodec.requireLog(cut.getApplied());
        require(cut.getApplied().getIndex() != 0 && Long.compareUnsigned(cut.getRoute().getDirectoryRevision(),
                cut.getApplied().getIndex()) <= 0, "Catalog route revision exceeds selected applied log");
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(cut.getObservedAt());
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(cut.getExpiresAt());
        Instant now = Instant.now();
        require(!observed.isAfter(now) && observed.isBefore(expires) && now.isBefore(expires)
                && !expires.isAfter(absoluteDeadline), "Expired or future catalog baseline cut");
        return expires;
    }

    private static void requireComplete(CoordinatorCatalogBaselineComplete complete, WorkerReadCut cut,
            CoordinatorMembershipReceipt member, RosterAccumulator roster) {
        require(complete.hasBaseline(), "Missing complete catalog baseline");
        RegistryReplyCodec.requireToken(complete.getCompletedSeal());
        var baseline = complete.getBaseline();
        CoordinatorMembershipIntentCodec.requireBaseline(baseline);
        require(baseline.getCatalogRoute().equals(cut.getRoute()) && baseline.getApplied().equals(cut.getApplied())
                && baseline.getGeneration() == cut.getGeneration()
                && baseline.getActivationVersion() == cut.getActivationVersion()
                && baseline.getRegistrationRevision() == member.getRegistrationRevision()
                && CoordinatorMembershipIntentCodec.digestEquals(baseline.getRegistrationSha256(),
                member.getRegistrationSha256()) && baseline.getCatalogCount() == roster.records.size()
                && CoordinatorMembershipIntentCodec.digestEquals(baseline.getCatalogRosterSha256(), roster.finish()),
                "Complete catalog roster, registration or fixed cut differs");
    }

    /** One streaming computation of the original exact server roster digest. */
    private static final class RosterAccumulator {
        private final Limits limits;
        private final ArrayList<CoordinatorCatalogRecord> records = new ArrayList<>();
        private final HashSet<String> names = new HashSet<>();
        private final MessageDigest digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        private ByteString previous;
        private long bytes;

        RosterAccumulator(Limits limits) {
            this.limits = limits;
            digest.update(ROSTER_DOMAIN);
        }

        void add(CoordinatorCatalogRecord record, WorkerReadCut cut) {
            var cell = record.getCanonicalCatalogCell();
            require(!record.getCatalogName().isBlank() && !record.getCatalogIncarnation().isBlank()
                    && record.hasDescriptorRevision() && record.getDescriptorRevision() > 0
                    && !cell.isEmpty() && cell.size() <= MAX_CELL_BYTES,
                    "Missing original exact current catalog cell");
            CoordinatorMembershipIntentCodec.nonzeroDigest(record.getDescriptorSha256());
            var verified = CatalogCellVerifier.verify(record);
            require(Long.compareUnsigned(verified.recordRevision(), cut.getApplied().getIndex()) <= 0,
                    "Catalog cell revision exceeds selected applied log");
            ByteString relative = verified.relativeCurrentKey();
            require(!relative.isEmpty() && relative.size() <= MAX_RELATIVE_KEY_BYTES
                    && names.add(record.getCatalogName())
                    && (previous == null || ByteString.unsignedLexicographicalComparator()
                            .compare(previous, relative) < 0),
                    "Duplicate or unordered exact current catalog cell");
            bytes = Math.addExact(bytes, (long) GENERATION_PREFIX_BYTES + relative.size() + cell.size());
            require(records.size() < limits.maximumRecords() && bytes <= limits.maximumBytes(),
                    "Complete catalog roster exceeds local bounds");
            frame(relative);
            frame(cell);
            previous = relative;
            records.add(record);
        }

        private void frame(ByteString value) {
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.size()).array());
            for (var buffer : value.asReadOnlyByteBufferList()) digest.update(buffer);
        }

        ByteString finish() {
            digest.update(ByteBuffer.allocate(Long.BYTES).putLong(records.size()).array());
            return ByteString.copyFrom(digest.digest());
        }
    }
}
