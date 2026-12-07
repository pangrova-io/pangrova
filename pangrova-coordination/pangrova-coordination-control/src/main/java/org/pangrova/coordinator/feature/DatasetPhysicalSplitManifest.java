package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.filesystem.api.object.ObjectLocation;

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
    static StoredPlan openOrSeal(DatasetPhysicalSplitPlan.Context context, ObjectLocation route,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, java.time.Clock clock,
            DatasetPhysicalManifest.Members enumerate) {
        var publication = DatasetPhysicalSplitPlan.requireRoute(context, route);
        var existing = store.find(key, intent, clock.instant());
        DatasetPhysicalManifest.Header header;
        if (existing.isPresent()) {
            header = existing.orElseThrow();
        } else {
            var sealed = store.sealMembers(key, intent, context.storageScopeSha256(), enumerate, clock);
            header = store.find(key, intent, clock.instant()).orElseThrow();
            if (!sealed.equals(header)) {
                throw new IllegalStateException("Persisted physical Dataset header differs from its seal");
            }
        }
        if (!header.logicalManifestSha256().equals(context.manifestSha256())
                || !header.storageScopeSha256().equals(context.storageScopeSha256())) {
            throw new IllegalStateException("Stored physical Dataset manifest differs from its admitted context");
        }
        return new StoredPlan(context, route, publication, store, key, intent, clock, header);
    }

    /**
     * Borrowed immutable header and bounded store access. No descriptor list or per-file cache
     * is retained across calls; each access rechecks the exact live lifecycle owner.
     */
    static final class StoredPlan {
        private final DatasetPhysicalSplitPlan.Context context;
        private final ObjectLocation route;
        private final ExactSourceReadContract.PhysicalLocatorPublication publication;
        private final DatasetPhysicalManifest.Store store;
        private final TrainingDatasetLifecycleStore.Key key;
        private final TrainingDatasetLifecycleStore.Intent intent;
        private final java.time.Clock clock;
        private final DatasetPhysicalManifest.Header header;

        StoredPlan(DatasetPhysicalSplitPlan.Context context, ObjectLocation route,
                ExactSourceReadContract.PhysicalLocatorPublication publication, DatasetPhysicalManifest.Store store,
                TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
                java.time.Clock clock, DatasetPhysicalManifest.Header header) {
            this.context = context;
            this.route = route;
            this.publication = publication;
            this.store = store;
            this.key = key;
            this.intent = intent;
            this.clock = clock;
            this.header = header;
        }

        String sha256() { return header.planSha256(); }

        Optional<DatasetPhysicalSplitPlan.Checkpoint> begin() {
            if (header.memberCount() == 0) return Optional.empty();
            var page = readNext("", 0);
            return Optional.of(initial(page.page().members().get(0).id()));
        }

        Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            var located = locate(checkpoint);
            var page = located.page();
            if (!checkpoint.exhausted()) return Optional.of(checkpoint);
            int index = located.index();
            if (index + 1 < page.members().size()) {
                return Optional.of(initial(page.members().get(index + 1).id()));
            }
            if (located.finalPage()) return Optional.empty();
            var next = readNext(page.lastMemberId(), Math.addExact(page.ordinal(), 1));
            return Optional.of(initial(next.page().members().get(0).id()));
        }

        /** Discover only bounded opaque member identities, independently from consumer progress. */
        DatasetPhysicalSplitPlan.MetadataPage metadataPage(
                Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit) {
            Objects.requireNonNull(after);
            if (limit <= 0 || limit > MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid Dataset metadata page limit");
            }
            Page page;
            boolean finalPage;
            int start;
            if (after.isEmpty()) {
                if (header.memberCount() == 0) return emptyMetadataPage();
                var first = readNext("", 0);
                page = first.page();
                finalPage = first.finalPage();
                start = 0;
            } else {
                var cursor = after.orElseThrow();
                var located = locate(new DatasetPhysicalSplitPlan.Checkpoint(
                        cursor.planSha256(), cursor.lastMemberId(), -1));
                page = located.page();
                finalPage = located.finalPage();
                start = located.index() + 1;
                if (start == page.members().size()) {
                    if (finalPage) return emptyMetadataPage();
                    var next = readNext(page.lastMemberId(), Math.addExact(page.ordinal(), 1));
                    page = next.page();
                    finalPage = next.finalPage();
                    start = 0;
                }
            }
            // A response contains identities from at most one stored page. A
            // short response may therefore still have a continuation.
            int end = Math.min(page.members().size(), start + limit);
            var ids = page.members().subList(start, end).stream().map(DatasetPhysicalSplitPlan.Member::id).toList();
            var next = end < page.members().size() || !finalPage
                    ? Optional.of(new DatasetPhysicalSplitPlan.MetadataCursor(sha256(), ids.get(ids.size() - 1)))
                    : Optional.<DatasetPhysicalSplitPlan.MetadataCursor>empty();
            return new DatasetPhysicalSplitPlan.MetadataPage(ids, next);
        }

        private static DatasetPhysicalSplitPlan.MetadataPage emptyMetadataPage() {
            return new DatasetPhysicalSplitPlan.MetadataPage(List.of(), Optional.empty());
        }

        DatasetPhysicalSplitPlan.Member requireCheckpoint(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            var located = locate(checkpoint);
            return located.page().members().get(located.index());
        }

        DatasetPhysicalSplitPlan.PreparedPage preparePage(DatasetPhysicalSplitPlan.Checkpoint from,
                org.pangrova.planner.analysis.AuthorizedRelation current, int maxRows) {
            return DatasetPhysicalSplitPlan.preparePage(context, requireCheckpoint(from), from, current, maxRows);
        }

        private DatasetPhysicalSplitPlan.Checkpoint initial(String memberId) {
            return new DatasetPhysicalSplitPlan.Checkpoint(sha256(), memberId, -1);
        }

        private Located locate(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
            if (!sha256().equals(checkpoint.planSha256())) {
                throw new IllegalStateException("Checkpoint belongs to another Dataset plan");
            }
            var stored = store.pageContaining(key, intent, sha256(), checkpoint.memberId(), clock.instant())
                    .orElseThrow(() -> new IllegalStateException("Checkpoint does not address an admitted member"));
            var page = decode(stored.page());
            for (int index = 0; index < page.members().size(); index++) {
                if (page.members().get(index).id().equals(checkpoint.memberId())) {
                    return new Located(page, index, stored.finalPage());
                }
            }
            throw new IllegalStateException("Stored physical page does not contain its requested member");
        }

        private Located readNext(String previous, int ordinal) {
            var stored = store.page(key, intent, sha256(), previous, clock.instant()).orElseThrow(
                    () -> new IllegalStateException("Sealed physical Dataset page is missing"));
            var page = decode(stored.page());
            if (page.ordinal() != ordinal || !page.previousMemberId().orElse("").equals(previous)
                    || (ordinal == 0 && stored.finalPage() != (page.members().size() == header.memberCount()))) {
                throw new IllegalStateException("Sealed physical Dataset successor differs from its page chain");
            }
            return new Located(page, 0, stored.finalPage());
        }

        private Page decode(DatasetPhysicalManifest.Page stored) {
            if (!sha256().equals(stored.planSha256()) || stored.members().size() > header.memberCount()) {
                throw new IllegalStateException("Stored physical page differs from its immutable header");
            }
            var members = stored.members().stream().map(member -> {
                try {
                    var split = org.pangrova.protocol.v2.DataSplit.parseFrom(member.split().canonicalSplitBytes());
                    var file = new DatasetPhysicalSplitPlan.QualifiedFile(member.split(),
                            ExactSourceReadContract.require(split));
                    DatasetPhysicalSplitPlan.requireQualified(context, route, publication, file);
                    if (!member.memberId().equals(DatasetPhysicalSplitPlan.memberId(context, file))) {
                        throw new IllegalStateException(
                                "Physical Dataset member differs from its committed descriptor");
                    }
                    return new DatasetPhysicalSplitPlan.Member(member.memberId(), file);
                } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
                    throw new IllegalArgumentException("Invalid stored physical descriptor", failure);
                }
            }).toList();
            return new Page(stored.planSha256(), stored.ordinal(),
                    Optional.of(stored.previousMemberId()).filter(value -> !value.isEmpty()),
                    members, stored.pageSha256());
        }

        private record Located(Page page, int index, boolean finalPage) {}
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
