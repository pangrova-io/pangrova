package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

/**
 * Exact internal descriptor-page contract for a sealed physical Dataset plan. The pages carry
 * existing GenerationSplit values and no storage credentials. This is neither a durable store
 * nor an authorization grant; a persistent owner must bind the header to an exact Dataset version.
 */
final class DatasetPhysicalSplitManifest {
    static final int MAX_PAGE_MEMBERS = DatasetPhysicalManifest.MAX_PAGE_MEMBERS;
    static final long MAX_PAGE_BYTES = DatasetPhysicalManifest.MAX_PAGE_BYTES;

    private DatasetPhysicalSplitManifest() {}

    record Header(String planSha256, int memberCount) {
        Header {
            if (!Sha256Digests.isSha256Hex(planSha256) || memberCount < 0
                    || memberCount > DatasetPhysicalSplitPlan.MAX_SPLITS) {
                throw new IllegalArgumentException("Invalid physical Dataset manifest header");
            }
        }
    }

    record Page(String planSha256, int ordinal, Optional<String> previousMemberId,
            List<DatasetPhysicalSplitPlan.Member> members, String pageSha256) {
        Page {
            Objects.requireNonNull(previousMemberId);
            Objects.requireNonNull(members);
            if (!Sha256Digests.isSha256Hex(planSha256) || ordinal < 0
                    || (ordinal == 0) != previousMemberId.isEmpty()
                    || previousMemberId.filter(value -> !Sha256Digests.isSha256Hex(value)).isPresent()
                    || members.isEmpty() || members.size() > MAX_PAGE_MEMBERS
                    || !Sha256Digests.isSha256Hex(pageSha256)) {
                throw new IllegalArgumentException("Invalid physical Dataset manifest page");
            }
            members = List.copyOf(members);
            String previous = previousMemberId.orElse("");
            long size = 0;
            for (var member : members) {
                if (!Sha256Digests.isSha256Hex(member.id()) || previous.compareTo(member.id()) >= 0) {
                    throw new IllegalArgumentException("Physical Dataset manifest page is not ordered");
                }
                size = Math.addExact(size, DatasetPhysicalSplitPlan.retainedBytes(member.file()));
                if (size > MAX_PAGE_BYTES) throw new IllegalArgumentException("Physical Dataset page is oversized");
                previous = member.id();
            }
            if (!Sha256Digests.equalSha256(pageSha256, digest(planSha256, ordinal, previousMemberId, members))) {
                throw new IllegalArgumentException("Physical Dataset manifest page differs from its commitment");
            }
        }

        static Page of(String planSha256, int ordinal, Optional<String> previous,
                List<DatasetPhysicalSplitPlan.Member> members) {
            return new Page(planSha256, ordinal, previous, members, digest(planSha256, ordinal, previous, members));
        }

        String lastMemberId() { return members.get(members.size() - 1).id(); }
    }

    static Header header(DatasetPhysicalSplitPlan plan) {
        return new Header(plan.sha256(), plan.members().size());
    }

    /** Emits complete ordered pages, bounded by both member count and retained descriptor bytes. */
    static void visit(DatasetPhysicalSplitPlan plan, Consumer<Page> visitor) {
        Objects.requireNonNull(visitor);
        var members = plan.members();
        int ordinal = 0;
        int start = 0;
        Optional<String> previous = Optional.empty();
        while (start < members.size()) {
            int end = start;
            long bytes = 0;
            while (end < members.size() && end - start < MAX_PAGE_MEMBERS) {
                long cost = DatasetPhysicalSplitPlan.retainedBytes(members.get(end).file());
                if (cost > MAX_PAGE_BYTES - bytes) break;
                bytes += cost;
                end++;
            }
            if (end == start) throw new IllegalStateException("Physical Dataset member exceeds the page budget");
            var page = Page.of(plan.sha256(), ordinal++, previous, members.subList(start, end));
            visitor.accept(page);
            previous = Optional.of(page.lastMemberId());
            start = end;
        }
    }

    /**
     * Seal complete inventory once; all subsequent requests borrow the durable header and
     * point-look up only the selected bounded page. The original seal verified the complete
     * ordered commitment under the retained lifecycle row lock.
     */
    static StoredPlan open(DatasetPhysicalSplitPlan.Context context, ObjectLocation route,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, java.time.Clock clock,
            Optional<String> expectedPlanSha256, DatasetPhysicalManifest.Members enumerate) {
        var publication = DatasetPhysicalSplitPlan.requireRoute(context, route);
        var manifest = DatasetStoredManifest.open(context.manifestSha256(), context.storageScopeSha256(),
                store, key, intent, clock, expectedPlanSha256, enumerate,
                member -> decodeFile(context, route, publication, member));
        return new StoredPlan(context, manifest);
    }

    /** Existing private whole-object serving retains its exact reader domain. */
    static final class StoredPlan implements DatasetPhysicalManifestCursor {
        private final DatasetPhysicalSplitPlan.Context context;
        private final DatasetStoredManifest<DatasetPhysicalSplitPlan.QualifiedFile> manifest;

        StoredPlan(DatasetPhysicalSplitPlan.Context context,
                DatasetStoredManifest<DatasetPhysicalSplitPlan.QualifiedFile> manifest) {
            this.context = context;
            this.manifest = manifest;
        }

        @Override
        public String sha256() { return manifest.sha256(); }

        @Override
        public Optional<DatasetPhysicalSplitPlan.Checkpoint> begin() { return manifest.begin(); }

        @Override
        public Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            return manifest.resume(checkpoint);
        }

        @Override
        public DatasetPhysicalSplitPlan.MetadataPage metadataPage(
                Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit) {
            return manifest.metadataPage(after, limit);
        }

        DatasetPhysicalSplitPlan.Member requireCheckpoint(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            var member = manifest.requireCheckpoint(checkpoint);
            return new DatasetPhysicalSplitPlan.Member(member.id(), member.descriptor());
        }

        DatasetPhysicalSplitPlan.PreparedPage preparePage(DatasetPhysicalSplitPlan.Checkpoint from,
                org.pangrova.planner.analysis.AuthorizedRelation current, int maxRows, List<String> columns) {
            return DatasetPhysicalSplitPlan.preparePage(context, requireCheckpoint(from), from, current, maxRows,
                    columns);
        }
    }

    private static DatasetStoredManifest.Decoded<DatasetPhysicalSplitPlan.QualifiedFile> decodeFile(
            DatasetPhysicalSplitPlan.Context context, ObjectLocation route,
            ExactSourceReadContract.PhysicalLocatorPublication publication,
            DatasetPhysicalManifest.Member member) {
        try {
            var split = org.pangrova.protocol.v2.DataSplit.parseFrom(member.split().canonicalSplitBytes());
            var file = new DatasetPhysicalSplitPlan.QualifiedFile(member.split(),
                    ExactSourceReadContract.require(split));
            DatasetPhysicalSplitPlan.requireQualified(context, route, publication, split);
            if (!member.memberId().equals(DatasetPhysicalSplitPlan.memberId(context, file))) {
                throw new IllegalStateException("Physical Dataset member differs from its committed descriptor");
            }
            return new DatasetStoredManifest.Decoded<>(file, DatasetPhysicalSplitPlan.retainedBytes(file),
                    wholeObjectPhysicalRows(split));
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid stored physical descriptor", failure);
        }
    }

    /** Only an already verified exact whole-object descriptor can supply this optional bound. */
    static OptionalLong wholeObjectPhysicalRows(org.pangrova.protocol.v2.DataSplit split) {
        var detail = split.getFileDetail();
        return detail.hasPhysicalFileScan() ? OptionalLong.of(detail.getPhysicalFileScan().getPhysicalRows())
                : OptionalLong.empty();
    }

    @FunctionalInterface
    interface PageEnumeration {
        void visit(Consumer<Page> visitor);
    }

    /**
     * Reopens only the complete exact committed sequence under the caller's already admitted context.
     * The existing in-memory total plan budget remains in force; restoring the bounded private plan
     * still materializes its immutable descriptors.
     */
    static DatasetPhysicalSplitPlan reopen(Header header, DatasetPhysicalSplitPlan.Context context,
            ObjectLocation route, PageEnumeration pages) {
        var replay = new Replay(header, context);
        var plan = DatasetPhysicalSplitPlan.replayQualified(context, route, visitor ->
                pages.visit(page -> replay.accept(page, visitor)));
        if (replay.failed || replay.count != header.memberCount()
                || !Sha256Digests.equalSha256(header.planSha256(), plan.sha256())) {
            throw new IllegalStateException("Physical Dataset manifest differs from its complete commitment");
        }
        return plan;
    }

    private static final class Replay {
        private final Header header;
        private final DatasetPhysicalSplitPlan.Context context;
        private Optional<String> previous = Optional.empty();
        private int ordinal;
        private int count;
        private boolean failed;

        Replay(Header header, DatasetPhysicalSplitPlan.Context context) {
            this.header = Objects.requireNonNull(header);
            this.context = Objects.requireNonNull(context);
        }

        void accept(Page page, Consumer<DatasetPhysicalSplitPlan.QualifiedFile> visitor) {
            try {
                requireNext(page);
                for (var member : page.members()) {
                    if (!member.id().equals(DatasetPhysicalSplitPlan.memberId(context, member.file()))) {
                        throw new IllegalStateException(
                                "Physical Dataset member differs from its committed descriptor");
                    }
                    visitor.accept(member.file());
                    count++;
                }
                ordinal++;
                previous = Optional.of(page.lastMemberId());
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        private void requireNext(Page page) {
            if (failed || !Sha256Digests.equalSha256(header.planSha256(), page.planSha256())
                    || ordinal != page.ordinal()
                    || !previous.equals(page.previousMemberId())
                    || page.members().size() > header.memberCount() - count) {
                throw new IllegalStateException("Physical Dataset manifest page sequence differs");
            }
        }
    }

    private static String digest(String planSha256, int ordinal, Optional<String> previous,
            List<DatasetPhysicalSplitPlan.Member> members) {
        return DatasetPhysicalManifest.pageDigest(planSha256, ordinal, previous.orElse(""), storedMembers(members));
    }

    private static List<DatasetPhysicalManifest.Member> storedMembers(List<DatasetPhysicalSplitPlan.Member> members) {
        return members.stream().map(member -> new DatasetPhysicalManifest.Member(
                member.id(), member.file().encoded())).toList();
    }
}
