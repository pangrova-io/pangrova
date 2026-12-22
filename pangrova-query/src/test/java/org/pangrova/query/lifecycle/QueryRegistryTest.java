package org.pangrova.query.lifecycle;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.exception.QueryRegistrationPendingException;
import org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryRegistryTest {
    @Test
    void authoritySetupFailureReleasesTheReservationWithoutPublishingOrCounting() {
        var registry = new QueryRegistry();
        var state = new QueryStateMachine();
        assertThatThrownBy(() -> registry.register("q", state, () -> {
            throw new IllegalStateException("authority lost");
        })).hasMessage("authority lost");
        assertThat(registry.get("q")).isNull();
        assertThat(registry.outstandingCount()).isZero();
        assertThat(registry.register("q", state, () -> {})).isNull();
        assertThat(registry.outstandingIds()).containsExactly("q");
        registry.complete("q", state, true);
        registry.complete("q", state, true);
        assertThat(registry.outstandingCount()).isZero();
        assertThat(registry.awaitDrain(0, () -> {})).isTrue();
    }

    @Test
    void pendingSubmissionReservationBlocksDrainUntilReleased() {
        var registry = new QueryRegistry();
        var state = new QueryStateMachine();
        assertThat(registry.reserveSubmission("candidate", state)).isTrue();
        assertThat(registry.reserveSubmission("candidate", new QueryStateMachine())).isFalse();
        assertThat(registry.outstandingCount()).isOne();
        assertThat(registry.awaitDrain(0, () -> {})).isFalse();
        registry.releaseSubmission("candidate", state);
        assertThat(registry.outstandingCount()).isZero();
        assertThat(registry.awaitDrain(0, () -> {})).isTrue();
    }

    @Test
    void registrationTransfersPendingReservationWithoutDrainGap() {
        var registry = new QueryRegistry();
        var state = new QueryStateMachine();
        assertThat(registry.reserveSubmission("candidate", state)).isTrue();
        assertThat(registry.register("candidate", state, () -> {})).isNull();
        registry.releaseSubmission("candidate", state);
        assertThat(registry.outstandingCount()).isOne();
        assertThat(registry.awaitDrain(0, () -> {})).isFalse();
        registry.complete("candidate", state, true);
        assertThat(registry.awaitDrain(0, () -> {})).isTrue();
    }

    @Test
    void recoveryCannotPublishACompetingLifetimeWhileCandidateAdmissionIsPending() {
        var registry = new QueryRegistry();
        var candidate = new QueryStateMachine();
        var recovered = new QueryStateMachine();
        var initialized = new AtomicInteger();
        assertThat(registry.reserveSubmission("shared", candidate)).isTrue();
        assertThatThrownBy(() -> registry.register("shared", recovered, initialized::incrementAndGet))
                .isInstanceOf(QueryRegistrationPendingException.class);
        assertThat(initialized).hasValue(0);
        assertThat(registry.get("shared")).isNull();
        registry.releaseSubmission("shared", candidate);
        assertThat(registry.register("shared", recovered, initialized::incrementAndGet)).isNull();
        assertThat(registry.get("shared")).isSameAs(recovered);
    }

    @Test
    void qualityReaderDrainsSeparatelyWithoutTakingOrReleasingTheParentCharge() {
        var registry = new QueryRegistry(true);
        var parent = new QueryStateMachine();
        var child = new QueryStateMachine();
        parent.setTenantId("tenant");
        child.setTenantId("tenant");
        registry.register("parent", parent, () -> {});
        assertThat(parent.tryTransition(QueryState.PLANNING)).isTrue();
        assertThat(registry.reserveSubmission("child", child)).isTrue();
        assertThat(registry.registerQualityRead("child", child)).isNull();
        registry.releaseSubmission("child", child);
        assertThat(registry.outstandingCount()).isEqualTo(2);
        assertThat(registry.tenantUsage("tenant")).isEqualTo(new LocalUsage(1, 0));
        assertThat(child.tryTransition(QueryState.CANCELLED)).isTrue();
        registry.complete("child", child, true);
        assertThat(registry.outstandingCount()).isOne();
        assertThat(registry.tenantUsage("tenant")).isEqualTo(new LocalUsage(1, 0));
        assertThat(parent.tryTransition(QueryState.CANCELLED)).isTrue();
        registry.complete("parent", parent, true);
        assertThat(registry.outstandingCount()).isZero();
        assertThat(registry.tenantUsage("tenant")).isEqualTo(new LocalUsage(0, 0));
    }

    @Test
    void tenantUsageReleasesQueuedAndConcurrentCapacityAtTheirOwnBoundaries() {
        var registry = new QueryRegistry(true);
        var queued = new QueryStateMachine();
        queued.setTenantId("tenant-a");
        var planning = new QueryStateMachine();
        planning.setTenantId("tenant-a");
        var other = new QueryStateMachine();
        other.setTenantId("tenant-b");
        assertThat(registry.reserveSubmission("queued", queued)).isTrue();
        assertThat(registry.tenantUsage("tenant-a")).isEqualTo(new LocalUsage(0, 0));

        registry.register("queued", queued, () -> {});
        registry.releaseSubmission("queued", queued);
        registry.register("planning", planning, () -> {});
        registry.register("other", other, () -> {});
        assertThat(registry.register("planning", new QueryStateMachine(), () -> {})).isSameAs(planning);
        assertThat(registry.tenantUsage("tenant-a")).isEqualTo(new LocalUsage(2, 2));
        assertThat(registry.tenantUsage("tenant-b")).isEqualTo(new LocalUsage(1, 1));

        assertThat(planning.tryTransition(QueryState.PLANNING)).isTrue();
        assertThat(queued.tryTransition(QueryState.CANCELLED)).isTrue();
        assertThat(registry.tenantUsage("tenant-a")).isEqualTo(new LocalUsage(2, 0));
        registry.complete("queued", queued, false);
        registry.complete("queued", queued, true);
        queued.confirmPhysicalRetirement();
        assertThat(registry.get("queued")).isSameAs(queued);
        assertThat(registry.tenantUsage("tenant-a")).isEqualTo(new LocalUsage(1, 0));

        assertThat(planning.tryTransition(QueryState.CANCELLED)).isTrue();
        registry.complete("planning", planning, true);
        assertThat(registry.tenantUsage("tenant-a")).isEqualTo(new LocalUsage(0, 0));
        assertThat(registry.tenantUsage("tenant-b")).isEqualTo(new LocalUsage(1, 1));
    }

    @Test
    void concurrentQueriesUpdateOneTenantWithoutLosingOccupancy() throws Exception {
        var registry = new QueryRegistry(true);
        var workers = Executors.newFixedThreadPool(8);
        try {
            List<java.util.concurrent.Callable<Void>> registrations = new ArrayList<>();
            List<java.util.concurrent.Callable<Void>> completions = new ArrayList<>();
            for (int index = 0; index < 64; index++) {
                String queryId = "query-" + index;
                var query = new QueryStateMachine();
                query.setTenantId("tenant");
                registrations.add(() -> {
                    registry.register(queryId, query, () -> {});
                    return null;
                });
                completions.add(() -> {
                    assertThat(query.tryTransition(QueryState.CANCELLED)).isTrue();
                    registry.complete(queryId, query, true);
                    return null;
                });
            }
            for (var registration : workers.invokeAll(registrations, 10, TimeUnit.SECONDS)) registration.get();
            assertThat(registry.tenantUsage("tenant")).isEqualTo(new LocalUsage(64, 64));

            for (var completion : workers.invokeAll(completions, 10, TimeUnit.SECONDS)) completion.get();
            assertThat(registry.tenantUsage("tenant")).isEqualTo(new LocalUsage(0, 0));
            assertThat(registry.snapshot()).hasSize(64);
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void readersCannotCancelHalfBoundQueryAndACompetitorCannotReopenIssuance() throws Exception {
        var registry = new QueryRegistry();
        var state = new QueryStateMachine();
        var started = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var first = executor.submit(() -> registry.register("q", state, () -> {
                started.countDown();
                try {
                    if (!finish.await(10, TimeUnit.SECONDS)) throw new AssertionError("initialization timed out");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }));
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(registry.get("q")).isNull();
            assertThat(registry.register("q", new QueryStateMachine(), () -> {
                throw new AssertionError("duplicate acquired authority");
            })).isSameAs(state);
            finish.countDown();
            assertThat(first.get(10, TimeUnit.SECONDS)).isNull();
            assertThat(registry.get("q")).isSameAs(state);
            assertThat(registry.outstandingCount()).isOne();
        } finally {
            finish.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void pageWalksEveryQueryExactlyOnceInNewestFirstOrder() {
        var registry = new QueryRegistry();
        var ids = new ArrayList<String>();
        for (int i = 0; i < 25; i++) {
            var id = String.format("q-%02d", i);
            registry.register(id, new QueryStateMachine(), () -> {});
            ids.add(id);
        }
        List<String> expected = ids.stream()
                .sorted(Comparator.<String, Instant>comparing(id -> registry.get(id).getCreatedAt())
                        .reversed()
                        .thenComparing(id -> id))
                .toList();

        var walked = new ArrayList<String>();
        int totalMatches = -1;
        for (int offset = 0; offset < ids.size(); offset += 4) {
            var page = registry.page(state -> true, offset, 4);
            totalMatches = page.totalMatches();
            assertThat(page.entries()).hasSizeLessThanOrEqualTo(4);
            page.entries().forEach(entry -> walked.add(entry.getKey()));
        }

        assertThat(totalMatches).isEqualTo(25);
        assertThat(walked).containsExactlyElementsOf(expected);
    }

    @Test
    void pageCountsOnlyMatchingStatesAndRepeatsTheSameProjection() {
        var registry = new QueryRegistry();
        for (int i = 0; i < 10; i++) {
            var state = new QueryStateMachine();
            if (i % 2 == 0) {
                state.tryTransition(QueryState.PLANNING);
                state.tryTransition(QueryState.SCHEDULING);
                state.tryTransition(QueryState.RUNNING);
            }
            registry.register("q-" + i, state, () -> {});
        }
        Predicate<QueryStateMachine> filter = state -> state.getState() == QueryState.RUNNING;

        var first = registry.page(filter, 0, 3);
        var repeated = registry.page(filter, 0, 3);
        assertThat(first.totalMatches()).isEqualTo(5);
        assertThat(first.entries().stream().map(Map.Entry::getKey).toList())
                .isEqualTo(repeated.entries().stream().map(Map.Entry::getKey).toList());
        assertThat(registry.page(filter, 4, 3).entries()).hasSize(1);
        var beyond = registry.page(filter, 5, 3);
        assertThat(beyond.entries()).isEmpty();
        assertThat(beyond.totalMatches()).isEqualTo(5);
    }

    @Test
    void pageRejectsOffsetsAndLimitsOutsideItsBound() {
        var registry = new QueryRegistry();
        assertThatThrownBy(() -> registry.page(state -> true, -1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> registry.page(state -> true, QueryRegistry.MAX_PAGE_OFFSET + 1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> registry.page(state -> true, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
