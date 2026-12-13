package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;

import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** One immutable, bounded durable page owner, independent of physical locator domain. */
final class DatasetStoredManifest<T> {
    record Decoded<T>(T descriptor, long retainedBytes, OptionalLong physicalRows) {
        Decoded(T descriptor, long retainedBytes) {
            this(descriptor, retainedBytes, OptionalLong.empty());
        }

        Decoded {
            Objects.requireNonNull(descriptor);
            Objects.requireNonNull(physicalRows);
            if (physicalRows.isPresent() && physicalRows.getAsLong() < 0) {
                throw new IllegalArgumentException("Invalid retained physical row extent");
            }
            if (retainedBytes <= 0 || retainedBytes > DatasetPhysicalManifest.MAX_PAGE_BYTES) {
                throw new IllegalArgumentException("Invalid retained manifest member cost");
            }
        }
    }

    record Member<T>(String id, T descriptor) {}

    @FunctionalInterface
    interface Decoder<T> {
        Decoded<T> decode(DatasetPhysicalManifest.Member member);
    }

    private record Located<T>(DatasetPhysicalManifest.Page page, int index, boolean finalPage,
            Optional<Member<T>> selected, OptionalLong physicalRows) {
        String memberId(int position) { return page.members().get(position).memberId(); }
        int size() { return page.members().size(); }
    }

    private final DatasetPhysicalManifest.Header header;
    private final DatasetPhysicalManifest.Store store;
    private final TrainingDatasetLifecycleStore.Key key;
    private final TrainingDatasetLifecycleStore.Intent intent;
    private final Clock clock;
    private final Decoder<T> decoder;

    private DatasetStoredManifest(DatasetPhysicalManifest.Header header, DatasetPhysicalManifest.Store store,
            TrainingDatasetLifecycleStore.Key key, TrainingDatasetLifecycleStore.Intent intent,
            Clock clock, Decoder<T> decoder) {
        this.header = header;
        this.store = store;
        this.key = key;
        this.intent = intent;
        this.clock = clock;
        this.decoder = decoder;
    }

    static <T> DatasetStoredManifest<T> openOrSeal(DatasetPhysicalSplitPlan.Context context,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock,
            DatasetPhysicalManifest.Members enumerate, Decoder<T> decoder) {
        return openOrSeal(context.manifestSha256(), context.storageScopeSha256(), store, key, intent, clock,
                enumerate, decoder);
    }

    /**
     * Only first discovery may seal a manifest. A prior cursor resolves one already sealed
     * plan or fails without starting a new source enumeration or intake.
     */
    static <T> DatasetStoredManifest<T> open(String logicalManifest, String storageScope,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock, Optional<String> expectedPlanSha256,
            DatasetPhysicalManifest.Members enumerate, Decoder<T> decoder) {
        if (expectedPlanSha256.isEmpty()) {
            return openOrSeal(logicalManifest, storageScope, store, key, intent, clock, enumerate, decoder);
        }
        return openValidated(requireReopenHeader(logicalManifest, storageScope, store, key, intent, clock,
                expectedPlanSha256.orElseThrow()), store, key, intent, clock, decoder);
    }

    static <T> DatasetStoredManifest<T> openOrSeal(String logicalManifest, String storageScope,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock,
            DatasetPhysicalManifest.Members enumerate, Decoder<T> decoder) {
        var header = store.find(key, intent, clock.instant()).orElseGet(() -> {
            var sealed = store.resumePrepared(key, intent, storageScope, clock)
                    .orElseGet(() -> store.sealMembers(key, intent, storageScope, enumerate, clock));
            var reopened = store.find(key, intent, clock.instant()).orElseThrow();
            if (!sealed.equals(reopened)) {
                throw new IllegalStateException("Persisted physical Dataset header differs from its seal");
            }
            return reopened;
        });
        return new DatasetStoredManifest<>(requireContext(header, logicalManifest, storageScope),
                store, key, intent, clock, decoder);
    }

    /** Reopen an existing immutable root without ever re-entering original provider observation. */
    static <T> DatasetStoredManifest<T> reopen(String logicalManifest, String storageScope,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock, String expectedPlanSha256, Decoder<T> decoder) {
        var header = store.find(key, intent, clock.instant()).orElseThrow(
                () -> new IllegalStateException("No sealed original physical Dataset manifest"));
        return openValidated(requireOriginalHeader(header, logicalManifest, storageScope, expectedPlanSha256),
                store, key, intent, clock, decoder);
    }

    /** Validate the durable cursor before acquiring another Native planning scope. */
    static DatasetPhysicalManifest.Header requireReopenHeader(String logicalManifest, String storageScope,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock, String expectedPlanSha256) {
        var header = store.find(key, intent, clock.instant()).orElseThrow(DatasetStoredManifest::wrongPlan);
        return requireOriginalHeader(header, logicalManifest, storageScope, expectedPlanSha256);
    }

    private static DatasetPhysicalManifest.Header requireOriginalHeader(DatasetPhysicalManifest.Header header,
            String logicalManifest, String storageScope, String expectedPlanSha256) {
        if (!Sha256Digests.equalSha256(header.planSha256(), expectedPlanSha256)) throw wrongPlan();
        return requireContext(header, logicalManifest, storageScope);
    }

    /** Page access still revalidates the exact original key, intent, plan and lease in the store. */
    static <T> DatasetStoredManifest<T> openValidated(DatasetPhysicalManifest.Header header,
            DatasetPhysicalManifest.Store store, TrainingDatasetLifecycleStore.Key key,
            TrainingDatasetLifecycleStore.Intent intent, Clock clock, Decoder<T> decoder) {
        return new DatasetStoredManifest<>(header, store, key, intent, clock, decoder);
    }

    private static DatasetPhysicalManifest.Header requireContext(DatasetPhysicalManifest.Header header,
            String logicalManifest, String storageScope) {
        if (!header.logicalManifestSha256().equals(logicalManifest)
                || !header.storageScopeSha256().equals(storageScope)) {
            throw new IllegalStateException("Stored physical Dataset manifest differs from its admitted context");
        }
        return header;
    }

    private static IllegalStateException wrongPlan() {
        return new IllegalStateException("Checkpoint belongs to another Dataset plan");
    }

    String sha256() { return header.planSha256(); }

    int count() { return header.memberCount(); }

    Optional<DatasetPhysicalSplitPlan.Checkpoint> begin() {
        if (count() == 0) return Optional.empty();
        return Optional.of(initial(readNext("", 0).memberId(0)));
    }

    Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
        var located = locate(checkpoint, false);
        if (!checkpoint.exhausted()) return Optional.of(checkpoint);
        if (located.index() + 1 < located.size()) {
            return Optional.of(initial(located.memberId(located.index() + 1)));
        }
        if (located.finalPage()) return Optional.empty();
        var next = readNext(located.page().lastMemberId(), Math.addExact(located.page().ordinal(), 1));
        return Optional.of(initial(next.memberId(0)));
    }

    DatasetPhysicalSplitPlan.MetadataPage metadataPage(
            Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit) {
        Objects.requireNonNull(after);
        if (limit <= 0 || limit > DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
            throw new IllegalArgumentException("Invalid Dataset metadata page limit");
        }
        Located<T> located;
        int start;
        if (after.isEmpty()) {
            if (count() == 0) return emptyMetadataPage();
            located = readNext("", 0);
            start = 0;
        } else {
            var cursor = after.orElseThrow();
            located = locate(new DatasetPhysicalSplitPlan.Checkpoint(cursor.planSha256(), cursor.lastMemberId(), -1),
                    false);
            start = located.index() + 1;
            if (start == located.size()) {
                if (located.finalPage()) return emptyMetadataPage();
                located = readNext(located.page().lastMemberId(), Math.addExact(located.page().ordinal(), 1));
                start = 0;
            }
        }
        // At most one sealed page contributes members to a discovery response.
        int end = Math.min(located.size(), start + limit);
        var ids = located.page().members().subList(start, end).stream()
                .map(DatasetPhysicalManifest.Member::memberId).toList();
        var next = end < located.size() || !located.finalPage()
                ? Optional.of(new DatasetPhysicalSplitPlan.MetadataCursor(sha256(), ids.get(ids.size() - 1)))
                : Optional.<DatasetPhysicalSplitPlan.MetadataCursor>empty();
        return new DatasetPhysicalSplitPlan.MetadataPage(ids, next);
    }

    Member<T> requireCheckpoint(DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
        return locate(checkpoint, true).selected().orElseThrow();
    }

    private DatasetPhysicalSplitPlan.Checkpoint initial(String memberId) {
        return new DatasetPhysicalSplitPlan.Checkpoint(sha256(), memberId, -1);
    }

    private static DatasetPhysicalSplitPlan.MetadataPage emptyMetadataPage() {
        return new DatasetPhysicalSplitPlan.MetadataPage(List.of(), Optional.empty());
    }

    private Located<T> locate(DatasetPhysicalSplitPlan.Checkpoint checkpoint, boolean retainDescriptor) {
        if (!sha256().equals(checkpoint.planSha256())) {
            throw wrongPlan();
        }
        var stored = store.pageContaining(key, intent, sha256(), checkpoint.memberId(), clock.instant())
                .orElseThrow(() -> new IllegalStateException("Checkpoint does not address an admitted member"));
        var located = verify(stored, checkpoint.memberId(), retainDescriptor);
        if (located.physicalRows().isPresent()
                && checkpoint.confirmedPosition() >= located.physicalRows().getAsLong()) {
            throw new IllegalArgumentException("Checkpoint exceeds the original physical row extent");
        }
        return located;
    }

    private Located<T> readNext(String previous, int ordinal) {
        var stored = store.page(key, intent, sha256(), previous, clock.instant()).orElseThrow(
                () -> new IllegalStateException("Sealed physical Dataset page is missing"));
        var page = stored.page();
        if (page.ordinal() != ordinal || !page.previousMemberId().equals(previous)
                || (ordinal == 0 && stored.finalPage() != (page.members().size() == count()))) {
            throw new IllegalStateException("Sealed physical Dataset successor differs from its page chain");
        }
        return verify(stored, page.members().get(0).memberId(), false);
    }

    /** Verify every member in order, but never retain the entire page of decoded descriptors. */
    private Located<T> verify(DatasetPhysicalManifest.LocatedPage stored, String memberId,
            boolean retainDescriptor) {
        var page = stored.page();
        if (!sha256().equals(page.planSha256()) || page.members().size() > count()) {
            throw new IllegalStateException("Stored physical page differs from its immutable header");
        }
        Member<T> selected = null;
        int index = -1;
        var physicalRows = OptionalLong.empty();
        long bytes = 0;
        for (int position = 0; position < page.members().size(); position++) {
            var member = page.members().get(position);
            var value = decoder.decode(member);
            bytes = Math.addExact(bytes, value.retainedBytes());
            if (bytes > DatasetPhysicalManifest.MAX_PAGE_BYTES) {
                throw new IllegalStateException("Physical Dataset page exceeds retained descriptor budget");
            }
            if (memberId.equals(member.memberId())) {
                index = position;
                physicalRows = value.physicalRows();
                if (retainDescriptor) selected = new Member<>(memberId, value.descriptor());
            }
        }
        if (index < 0) {
            throw new IllegalStateException("Stored physical page does not contain its requested member");
        }
        return new Located<>(page, index, stored.finalPage(), Optional.ofNullable(selected), physicalRows);
    }
}
