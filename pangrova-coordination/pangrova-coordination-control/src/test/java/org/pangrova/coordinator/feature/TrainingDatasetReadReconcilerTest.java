package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TrainingDatasetReadReconcilerTest {
    private static final Instant NOW = Instant.parse("2026-01-01T01:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final String MANIFEST = "a".repeat(64);
    private static final Key KEY = new Key(new TrainingDatasetId("tenant", "cat", "db", "dataset"), 1L);

    private final ConcurrentNavigableMap<String, Pending> pending = new ConcurrentSkipListMap<>();
    private TrainingDatasetReadReconciler reconciler =
            new TrainingDatasetReadReconciler(TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS, Long.MAX_VALUE, () -> 0);
    private final Store store = new Store();
    private final Set<String> retired = new HashSet<>();
    private final List<String> cancelled = new ArrayList<>();
    private final List<ReadLease> observedClosing = new ArrayList<>();
    private final Map<String, RuntimeException> cancelFailures = new HashMap<>();

    /** A local registration is identity-based; two entries may contain the same request. */
    private static final class Pending {
        private final ReadRequest request;

        Pending(ReadRequest request) {
            this.request = request;
        }
    }

    private Pending add(String id, TrainingDatasetReadStrategy strategy, Instant expires, TrainingDatasetReadState state) {
        var request = strategy == TrainingDatasetReadStrategy.MATERIALIZED
                ? new ReadRequest(KEY, MANIFEST, "trainer", id, 0, 10, List.of("id"),
                        "worker", "worker-incarnation", "owner", "owner-incarnation", 43, expires)
                : ReadRequest.snapshot(KEY, MANIFEST, "trainer", id, List.of("id"),
                        "owner", "owner-incarnation", 43, expires);
        var entry = new Pending(request);
        pending.put(id, entry);
        if (state != null) store.leases.put(id, lease(request, state));
        return entry;
    }

    private static ReadLease lease(ReadRequest request, TrainingDatasetReadState state) {
        return new ReadLease(request, request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT ? null : "generation", state);
    }

    private void poll() {
        reconciler.poll(pending, entry -> entry.request, store.api(),
                retired::contains, this::cancel, lease -> {
                    observedClosing.add(lease);
                    cancel(lease.request().readId());
                }, CLOCK);
    }

    private void cancel(String readId) {
        var failure = cancelFailures.get(readId);
        if (failure != null) throw failure;
        cancelled.add(readId);
    }

    @Test
    void revokedActiveReaderClosesWhileAuthorizedReadAndDrainRemainIndependent() {
        var revoked = add("a-revoked", TrainingDatasetReadStrategy.MATERIALIZED,
                NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("b-authorized", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60),
                TrainingDatasetReadState.ACTIVE);
        add("c-preparing", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60),
                TrainingDatasetReadState.PREPARING);
        store.revoked.add("a-revoked");
        cancelFailures.put("a-revoked", new IllegalStateException("cancel transport unavailable"));

        assertThrows(IllegalStateException.class, this::poll);
        assertEquals(List.of("a-revoked", "b-authorized"), store.authorizationRechecks);
        assertEquals(TrainingDatasetReadState.CLOSING, store.leases.get("a-revoked").state());
        assertEquals(TrainingDatasetReadState.ACTIVE, store.leases.get("b-authorized").state());
        assertSame(revoked, pending.get("a-revoked"));

        cancelFailures.clear();
        poll();
        assertEquals(List.of("a-revoked"), cancelled);
        assertEquals(List.of("a-revoked", "b-authorized", "b-authorized"), store.authorizationRechecks);
        assertSame(revoked, pending.get("a-revoked"));
        store.leases.put("a-revoked", lease(revoked.request, TrainingDatasetReadState.DRAINED));
        poll();
        assertFalse(pending.containsKey("a-revoked"));
    }

    @Test
    void laterClosingAndDrainedReadersProgressEvenWhenFirstLookupFails() {
        var failed = add("a-failed", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.CLOSING);
        add("b-closing", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.CLOSING);
        add("c-drained", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.DRAINED);
        var failure = new IllegalStateException("temporary lookup failure");
        store.lookupFailures.put("a-failed", failure);

        var pollFailure = assertThrows(IllegalStateException.class, this::poll);
        assertTrue(pollFailure.getMessage().contains("a-failed"));
        assertSame(failure, pollFailure.getCause());
        assertEquals(List.of("a-failed", "b-closing", "c-drained"), store.lookups);
        assertEquals(List.of("b-closing"), cancelled);
        assertSame(failed, pending.get("a-failed"));
        assertTrue(pending.containsKey("b-closing"));
        assertFalse(pending.containsKey("c-drained"));
        assertEquals(1, store.recoveryCalls);

        // The failed read is retried; only its separately proved drain forgets it.
        store.lookupFailures.clear();
        store.leases.put("a-failed", lease(failed.request, TrainingDatasetReadState.DRAINED));
        poll();
        assertFalse(pending.containsKey("a-failed"));
        assertTrue(pending.containsKey("b-closing"));
        assertEquals(2, store.recoveryCalls);
    }

    @Test
    void retirementAndCancelFailuresDoNotAbandonLaterReadsOrRecovery() {
        add("a-snapshot", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("b-cancel", TrainingDatasetReadStrategy.MATERIALIZED, NOW.minusSeconds(1), TrainingDatasetReadState.ACTIVE);
        add("c-snapshot", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        retired.addAll(List.of("a-snapshot", "c-snapshot"));
        store.provenRetired.add("c-snapshot");
        var reconciliation = new IllegalStateException("retirement lookup failed");
        var cancellation = new IllegalStateException("cancel request failed");
        var recovery = new IllegalStateException("durable recovery failed");
        store.reconcileFailures.put("a-snapshot", reconciliation);
        cancelFailures.put("b-cancel", cancellation);
        store.recoveryFailure = recovery;

        var failure = assertThrows(IllegalStateException.class, this::poll);
        assertSame(reconciliation, failure.getCause());
        assertEquals(2, failure.getSuppressed().length);
        assertSame(cancellation, failure.getSuppressed()[0].getCause());
        assertSame(recovery, failure.getSuppressed()[1]);
        assertEquals(List.of("a-snapshot", "c-snapshot"), store.reconciled);
        assertEquals(Set.of("a-snapshot", "b-cancel"), pending.keySet());
        assertEquals(1, store.recoveryCalls);
    }

    @Test
    void exactProofRulesRetainUnprovenReadsAndRemoveOnlyTheObservedEntry() {
        add("a-active", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("b-expired", TrainingDatasetReadStrategy.MATERIALIZED, NOW, null);
        add("c-closing", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.CLOSING);
        add("d-unproved", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("e-proved", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("f-absent-retired", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), null);
        var replaced = add("g-replaced", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.DRAINED);
        var replacement = new Pending(replaced.request);
        store.beforeLookup = readId -> {
            if ("g-replaced".equals(readId)) pending.put(readId, replacement);
        };
        retired.addAll(List.of("d-unproved", "e-proved", "f-absent-retired"));
        store.provenRetired.add("e-proved");

        poll();

        assertEquals(List.of("b-expired", "c-closing"), cancelled);
        assertEquals(List.of(store.leases.get("c-closing")), observedClosing);
        assertEquals(List.of("d-unproved", "e-proved"), store.reconciled);
        assertEquals(Set.of("a-active", "b-expired", "c-closing", "d-unproved", "g-replaced"),
                pending.keySet());
        assertSame(replacement, pending.get("g-replaced"));
        assertEquals(1, store.recoveryCalls);
    }

    @Test
    void reusedFailureInstanceIsReportedWithoutSelfSuppression() {
        add("a-first", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        add("b-second", TrainingDatasetReadStrategy.MATERIALIZED, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        var sharedFailure = new IllegalStateException("dependency unavailable");
        store.lookupFailures.put("a-first", sharedFailure);
        store.lookupFailures.put("b-second", sharedFailure);
        store.recoveryFailure = sharedFailure;

        var failure = assertThrows(IllegalStateException.class, this::poll);
        assertSame(sharedFailure, failure.getCause());
        assertSame(sharedFailure, failure.getSuppressed()[0].getCause());
        assertSame(sharedFailure, failure.getSuppressed()[1]);
        assertEquals(2, pending.size());
        assertEquals(1, store.recoveryCalls);
    }

    @Test
    void boundedPagesRotateAcrossLiveReadersWithoutRestartingAtTheFirstKey() {
        reconciler = new TrainingDatasetReadReconciler(3, Long.MAX_VALUE, () -> 0);
        for (int i = 0; i < 8; i++) {
            add("read-" + i, TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60),
                    TrainingDatasetReadState.ACTIVE);
        }
        for (int i = 0; i < 3; i++) poll();
        assertEquals(List.of("read-0", "read-1", "read-2", "read-3", "read-4", "read-5", "read-6", "read-7"),
                store.lookups);
        assertEquals(List.of(3, 3, 2), store.batches);
        assertEquals(3, store.recoveryCalls);
        poll();
        assertEquals(List.of("read-0", "read-1", "read-2"), store.lookups.subList(8, 11));
    }

    @Test
    void liveSweepHighKeyIsFrozenDespiteLaterAdmissions() {
        reconciler = new TrainingDatasetReadReconciler(2, Long.MAX_VALUE, () -> 0);
        for (String readId : List.of("a", "b", "c")) {
            add(readId, TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        }
        poll();
        add("d", TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        poll();
        assertEquals(List.of("a", "b", "c"), store.lookups);
        poll();
        assertEquals(List.of("a", "b", "c", "a", "b"), store.lookups);
        poll();
        assertEquals(List.of("a", "b", "c", "a", "b", "c", "d"), store.lookups);
    }

    @Test
    void softTimeBudgetAdvancesOnlyActuallyReconciledReads() {
        var nanos = new AtomicLong();
        reconciler = new TrainingDatasetReadReconciler(5, 10, nanos::get);
        for (int i = 0; i < 4; i++) {
            add("read-" + i, TrainingDatasetReadStrategy.SNAPSHOT, NOW.minusSeconds(1),
                    TrainingDatasetReadState.CLOSING);
        }
        // A full batch observation can take longer than the maintenance interval.
        // At least one read progresses; each skipped key is revisited next time.
        store.onBatch = () -> nanos.addAndGet(11);
        for (int i = 0; i < 4; i++) poll();
        assertEquals(List.of("read-0", "read-1", "read-2", "read-3"), cancelled);
        assertEquals(List.of(4, 3, 2, 1), store.batches);
        assertEquals(4, store.recoveryCalls);
    }

    @Test
    void largeReaderCohortUsesBoundedBatchQueriesInsteadOfPerReadLookups() {
        for (int i = 0; i < 1000; i++) {
            add(String.format(java.util.Locale.ROOT, "read-%04d", i), TrainingDatasetReadStrategy.SNAPSHOT,
                    NOW.plusSeconds(60), TrainingDatasetReadState.ACTIVE);
        }
        for (int i = 0; i < 4; i++) poll();
        assertEquals(List.of(256, 256, 256, 232), store.batches);
        assertEquals(1000, new HashSet<>(store.lookups).size());
        assertEquals(0, store.singleLookups);
        assertEquals(4, store.recoveryCalls);
    }

    @Test
    void durableExpiryProgressesAfterLossOfAllLocalRegistrations() {
        var first = add("first-expired", TrainingDatasetReadStrategy.MATERIALIZED, NOW,
                TrainingDatasetReadState.ACTIVE);
        var second = add("second-expired", TrainingDatasetReadStrategy.SNAPSHOT, NOW,
                TrainingDatasetReadState.PREPARING);
        pending.clear(); // a fresh coordinator knows neither local owner
        store.expired = List.of(TrainingDatasetLifecycleStore.ReadIdentity.of(first.request),
                TrainingDatasetLifecycleStore.ReadIdentity.of(second.request));

        poll();

        assertEquals(List.of("first-expired", "second-expired"), cancelled);
        assertTrue(pending.isEmpty());
        assertEquals(1, store.expiryCalls);
        assertEquals(1, store.recoveryCalls);
        assertEquals(TrainingDatasetReadState.CLOSING, store.leases.get("first-expired").state());
        assertEquals(TrainingDatasetReadState.CLOSING, store.leases.get("second-expired").state());
        poll();
        assertEquals(List.of("first-expired", "second-expired", "first-expired", "second-expired"), cancelled);
        // Only independently observed terminal drain removes durable close work.
        store.leases.put("first-expired", lease(first.request, TrainingDatasetReadState.DRAINED));
        store.leases.put("second-expired", lease(second.request, TrainingDatasetReadState.DRAINED));
        poll();
        assertEquals(4, cancelled.size());
    }

    @Test
    void persistedClosingReadsContinueAcrossPagesAndRetryAfterOrdinaryCancellationFailure() {
        for (int i = 0; i < 40; i++) {
            add(String.format(java.util.Locale.ROOT, "closing-%02d", i),
                    TrainingDatasetReadStrategy.SNAPSHOT, NOW.plusSeconds(60), TrainingDatasetReadState.CLOSING);
        }
        pending.clear();
        cancelFailures.put("closing-00", new IllegalStateException("temporary cancellation transport failure"));
        assertThrows(IllegalStateException.class, this::poll);
        assertEquals(31, cancelled.size());
        assertEquals("closing-01", cancelled.get(0));
        assertEquals("closing-31", cancelled.get(30));
        poll();
        assertEquals(39, cancelled.size());
        assertEquals("closing-39", cancelled.get(38));

        // A new sweep reopens the original durable intent even without the old local registration.
        cancelFailures.clear();
        poll();
        assertEquals("closing-00", cancelled.get(39));
        assertEquals(3, store.recoveryCalls);
        assertTrue(pending.isEmpty());
        assertEquals(40, store.leases.values().stream()
                .filter(value -> value.state() == TrainingDatasetReadState.CLOSING).count());
    }

    /**
     * Deterministic in-memory adapter of the real lifecycle SPI. Unexpected
     * operations (including recordDrained) fail: polling owns no drain authority.
     */
    private static final class Store {
        private final Map<String, ReadLease> leases = new HashMap<>();
        private final Map<String, RuntimeException> lookupFailures = new HashMap<>();
        private final Map<String, RuntimeException> reconcileFailures = new HashMap<>();
        private final Set<String> provenRetired = new HashSet<>();
        private final Set<String> revoked = new HashSet<>();
        private final List<String> authorizationRechecks = new ArrayList<>();
        private final List<String> lookups = new ArrayList<>();
        private final List<Integer> batches = new ArrayList<>();
        private int singleLookups;
        private Runnable onBatch = () -> { };
        private final List<String> reconciled = new ArrayList<>();
        private Consumer<String> beforeLookup = ignored -> { };
        private RuntimeException recoveryFailure;
        private int recoveryCalls;
        private int expiryCalls;
        private List<TrainingDatasetLifecycleStore.ReadIdentity> expired = List.of();

        TrainingDatasetLifecycleStore api() {
            return (TrainingDatasetLifecycleStore) Proxy.newProxyInstance(
                    TrainingDatasetLifecycleStore.class.getClassLoader(),
                    new Class<?>[]{TrainingDatasetLifecycleStore.class}, (proxy, method, args) ->
                    switch (method.getName()) {
                        case "findReads" -> {
                            @SuppressWarnings("unchecked")
                            var identities = (List<TrainingDatasetLifecycleStore.ReadIdentity>) args[0];
                            batches.add(identities.size());
                            onBatch.run();
                            for (var identity : identities) {
                                var failure = lookupFailures.get(identity.readId());
                                if (failure != null) throw failure;
                            }
                            var result = new HashMap<TrainingDatasetLifecycleStore.ReadIdentity, ReadLease>();
                            for (var identity : identities) {
                                assertEquals("tenant", identity.tenantId());
                                String readId = identity.readId();
                                lookups.add(readId);
                                beforeLookup.accept(readId);
                                var lease = leases.get(readId);
                                if (lease != null) result.put(identity, lease);
                            }
                            yield Map.copyOf(result);
                        }
                        case "findRead" -> {
                            singleLookups++;
                            assertEquals("tenant", args[0]);
                            String readId = (String) args[1];
                            lookups.add(readId);
                            beforeLookup.accept(readId);
                            var failure = lookupFailures.get(readId);
                            if (failure != null) throw failure;
                            yield Optional.ofNullable(leases.get(readId));
                        }
                        case "reconcileSnapshotRead" -> {
                            var request = (ReadRequest) args[0];
                            assertEquals(NOW, args[1]);
                            assertEquals(TrainingDatasetReadStrategy.SNAPSHOT, request.strategy());
                            reconciled.add(request.readId());
                            var failure = reconcileFailures.get(request.readId());
                            if (failure != null) throw failure;
                            yield provenRetired.contains(request.readId());
                        }
                        case "requestCloseIfAuthorizationRevoked" -> {
                            var request = (ReadRequest) args[0];
                            assertEquals(NOW, args[1]);
                            authorizationRechecks.add(request.readId());
                            if (!revoked.contains(request.readId())) yield Optional.empty();
                            var closing = lease(request, TrainingDatasetReadState.CLOSING);
                            leases.put(request.readId(), closing);
                            yield Optional.of(closing);
                        }
                        case "requestExpiredDataReads" -> {
                            assertEquals(32, args[0]);
                            assertEquals(NOW, args[1]);
                            expiryCalls++;
                            var closed = expired;
                            for (var identity : closed) {
                                var read = leases.get(identity.readId());
                                leases.put(identity.readId(), lease(read.request(), TrainingDatasetReadState.CLOSING));
                            }
                            expired = List.of();
                            yield closed;
                        }
                        case "closingDataReads" -> {
                            assertEquals(32, args[1]);
                            @SuppressWarnings("unchecked")
                            var cursor = (Optional<TrainingDatasetLifecycleStore.ClosingReadCursor>) args[0];
                            var closing = leases.values().stream().filter(read ->
                                    read.state() == TrainingDatasetReadState.CLOSING)
                                    .map(read -> TrainingDatasetLifecycleStore.ReadIdentity.of(read.request()))
                                    .sorted(java.util.Comparator.comparing(
                                            TrainingDatasetLifecycleStore.ReadIdentity::readId)).toList();
                            if (closing.isEmpty()) {
                                yield new TrainingDatasetLifecycleStore.ClosingReadPage(
                                        List.of(), Optional.empty());
                            }
                            var through = cursor.map(TrainingDatasetLifecycleStore.ClosingReadCursor::through)
                                    .orElse(closing.get(closing.size() - 1));
                            var page = closing.stream().filter(read -> read.readId().compareTo(through.readId()) <= 0
                                    && cursor.map(value -> read.readId().compareTo(value.after().readId()) > 0)
                                            .orElse(true)).limit(32).toList();
                            var next = page.size() == 32 && !page.get(page.size() - 1).equals(through)
                                    ? Optional.of(new TrainingDatasetLifecycleStore.ClosingReadCursor(
                                            page.get(page.size() - 1), through))
                                    : Optional.<TrainingDatasetLifecycleStore.ClosingReadCursor>empty();
                            yield new TrainingDatasetLifecycleStore.ClosingReadPage(page, next);
                        }
                        case "reconcileRetiredSnapshotReads" -> {
                            assertEquals(32, args[0]);
                            assertEquals(NOW, args[1]);
                            recoveryCalls++;
                            if (recoveryFailure != null) throw recoveryFailure;
                            yield 0;
                        }
                        default -> throw new AssertionError("Unexpected lifecycle operation: " + method);
                    });
        }
    }
}
