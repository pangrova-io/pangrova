package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Exact internal descriptor-page contract for a sealed physical Dataset plan. The pages carry
 * existing GenerationSplit values and no storage credentials. This is neither a durable store
 * nor an authorization grant; a persistent owner must bind the header to an exact Dataset version.
 */
final class DatasetPhysicalSplitManifest {
    static final int MAX_PAGE_MEMBERS = 256;
    static final long MAX_PAGE_BYTES = 1024L * 1024;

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

    @FunctionalInterface
    interface PageEnumeration {
        void visit(Consumer<Page> visitor);
    }

    /**
     * Reopens only the complete exact committed sequence under the caller's already admitted context.
     * The existing in-memory total plan budget remains in force; this does not implement durable paging.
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
        var hash = Sha256Digests.sha256();
        for (String field : List.of("dataset-physical-manifest-page-v1", planSha256, Integer.toString(ordinal),
                previous.orElse(""), Integer.toString(members.size()))) {
            Sha256Digests.updateUtf8Frame(hash, field);
        }
        for (var member : members) {
            Sha256Digests.updateUtf8Frame(hash, member.id());
            Sha256Digests.updateUtf8Frame(hash, member.file().encoded().splitSha256());
        }
        return HexFormat.of().formatHex(hash.digest());
    }
}
