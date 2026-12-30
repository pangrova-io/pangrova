package org.pangrova.server.coordinator.bootstrap;

// behaviour: index.build-claim-ownership

import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IndexBuildClient.Action;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs against the original MetaServer and a real SQL-created and rebuilt index in query-host --index. */
record LiveIndexBuildClaimOwnership(MetaIndexBuildClaims claims, String id) {
    private static final Duration LIMIT = Duration.ofSeconds(5);

    void verify() throws Exception {
        delayedOldReleaseMustNotDeleteReplacementClaim();
        delayedOldHeartbeatMustNotRenewReplacementClaim();
        ownershipAndGenerationAreRequiredForMutation();
        delayedHeartbeatDoesNotMoveClockBackAndReplacementKeepsItsOwnership();
        concurrentAcquisitionHasExactlyOneWinner();
    }

    private void delayedOldReleaseMustNotDeleteReplacementClaim() {
        assertThat(claims.tryClaim(id, 0, "old-release", Instant.now())).isTrue();
        assertThat(claims.release(id, 0, "old-release")).isTrue();
        assertThat(claims.tryClaim(id, 0, "new-release", Instant.now())).isTrue();
        assertThat(claims.release(id, 0, "old-release")).isFalse();
        assertThat(claims.tryClaim(id, 0, "contender", Instant.now())).isFalse();
        assertThat(claims.release(id, 0, "new-release")).isTrue();
    }

    private void delayedOldHeartbeatMustNotRenewReplacementClaim() {
        assertThat(claims.tryClaim(id, 0, "old-heartbeat", Instant.now())).isTrue();
        assertThat(claims.release(id, 0, "old-heartbeat")).isTrue();
        var replacement = claims.apply(id, 0, "new-heartbeat", Action.ACQUIRE);
        assertThat(replacement.accepted()).isTrue();
        assertThat(replacement.heartbeat()).isPresent();
        assertThat(claims.heartbeat(id, 0, "old-heartbeat", Instant.now().plusSeconds(30))).isFalse();
        var held = claims.apply(id, 0, "new-heartbeat", Action.INSPECT);
        assertThat(held).isEqualTo(replacement);
        assertThat(claims.release(id, 0, "new-heartbeat")).isTrue();
    }

    private void ownershipAndGenerationAreRequiredForMutation() {
        var now = Instant.now();
        assertThat(claims.tryClaim(id, 0, "first", now)).isTrue();
        assertThat(claims.tryClaim(id, 0, "first", now)).isFalse();
        assertThat(claims.tryClaim(id, 1, "second", now)).isTrue();
        assertThat(claims.release(id, 1, "first")).isFalse();
        assertThat(claims.heartbeat(id, 1, "first", now.plusSeconds(2))).isFalse();
        assertThat(claims.release(id, 0, "first")).isTrue();
        assertThat(claims.release(id, 0, "first")).isFalse();
        assertThat(claims.heartbeat(id, 0, "first", now)).isFalse();
        assertThat(claims.tryClaim(id, 0, "replacement", now)).isTrue();
        assertThat(claims.release(id, 1, "second")).isTrue();
        assertThat(claims.release(id, 0, "replacement")).isTrue();
    }

    private void delayedHeartbeatDoesNotMoveClockBackAndReplacementKeepsItsOwnership() {
        var now = Instant.now();
        assertThat(claims.tryClaim(id, 0, "attempt", now)).isTrue();
        assertThat(claims.heartbeat(id, 0, "attempt", now.plusSeconds(20))).isTrue();
        Instant before = claims.apply(id, 0, "attempt", Action.INSPECT).heartbeat().orElseThrow();
        assertThat(claims.heartbeat(id, 0, "attempt", now.plusSeconds(10))).isTrue();
        Instant after = claims.apply(id, 0, "attempt", Action.INSPECT).heartbeat().orElseThrow();
        assertThat(after).isAfterOrEqualTo(before);
        assertThat(claims.release(id, 0, "attempt")).isTrue();
        assertThat(claims.tryClaim(id, 0, "successor", now.plusSeconds(21))).isTrue();
        assertThat(claims.heartbeat(id, 0, "attempt", now.plusSeconds(30))).isFalse();
        assertThat(claims.release(id, 0, "attempt")).isFalse();
        assertThat(claims.heartbeat(id, 0, "successor", now.plusSeconds(22))).isTrue();
        assertThat(claims.release(id, 0, "successor")).isTrue();
    }

    private void concurrentAcquisitionHasExactlyOneWinner() throws Exception {
        var executor = Executors.newFixedThreadPool(4);
        var ready = new CountDownLatch(4);
        var go = new CountDownLatch(1);
        var attempts = new ArrayList<Future<Boolean>>();
        try {
            for (int i = 0; i < 4; i++) {
                String owner = "parallel-" + i;
                attempts.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(5, TimeUnit.SECONDS)).isTrue();
                    return claims.tryClaim(id, 0, owner, Instant.now());
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            var winners = new ArrayList<Integer>();
            for (int i = 0; i < attempts.size(); i++) {
                if (attempts.get(i).get(5, TimeUnit.SECONDS)) winners.add(i);
            }
            assertThat(winners).hasSize(1);
            assertThat(claims.release(id, 0, "parallel-" + winners.get(0))).isTrue();
        } finally {
            go.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    /** Hold the actual channel past shutdown. A closed backend must never synthesize a claim outcome. */
    Runnable disconnected() {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var selected = claims.select(deadline, MetaCallDeadline.start(deadline, LIMIT));
        return () -> {
            for (Action action : new Action[]{Action.ACQUIRE, Action.HEARTBEAT, Action.RELEASE}) {
                var until = MetaCallDeadline.absoluteAfter(LIMIT);
                assertThatThrownBy(() -> selected.apply(id, 0, "offline", action, until,
                        MetaCallDeadline.start(until, LIMIT))).isInstanceOf(CatalogBackendException.class);
            }
        };
    }
}
