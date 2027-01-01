package org.pangrova.shuffle.server;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;

import java.io.ByteArrayInputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Positive retirement handoff and independently leased exact HTTP version reclamation. */
final class ReservedShuffleRetirementScenario {
    private static final String SHUFFLE = "retire";
    private static final byte[] PAYLOAD = {8, 1, 3};
    private static final String DIGEST = Sha256Digests.sha256Hex(PAYLOAD);

    private ReservedShuffleRetirementScenario() {}

    static void exercise(ReservedShuffleObjectHttpFixture http) throws Exception {
        var scope = new ReservedShuffleFixture(SHUFFLE);
        var ledger = new ShuffleObjectPublications(scope.ledger);
        var objects = new ReservedShuffleObjects(ledger, http.storage, http.location);
        var gc = new ReservedShuffleReclaimer(scope.ledger, http.storage, http.location);
        Slot published = slot(scope, objects, "published");
        objects.submit(published, bytes());
        var original = objects.verifyAndPublish(published).revision();
        // An out-of-band replacement must never be deleted by exact retirement of the admitted write.
        var replacement = http.storage.putReservedRevision(http.location, published.path(), bytes(), PAYLOAD.length, null);
        var held = ledger.beginVerification(published);
        scope.settle(published.reservation());
        var late = slot(scope, objects, "late");
        ledger.start(late);
        var delayedAck = http.storage.putReservedRevision(http.location, late.path(), bytes(), PAYLOAD.length, null);
        var unknown = slot(scope, objects, "lost");
        http.loseReply = true;
        assertThatThrownBy(() -> objects.submit(unknown, bytes())).hasMessageContaining("acknowledged");
        http.loseReply = false;
        var untracked = http.storage.putReservedRevision(http.location,
                "@submissions/" + UUID.randomUUID(), bytes(), PAYLOAD.length, null);
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        assertThat(http.deletes).hasValue(0);
        scope.ledger.revoke();
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        scope.ledger.advance(61_001);
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        scope.ledger.retire();
        assertThat(ledger.find(SHUFFLE, published.logical())).isEmpty();
        // Loss of the verifying process must retain its object indefinitely, not merely for a timeout.
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        ledger.acknowledge(late, delayedAck);
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse(); // persisted provider ACK is not proof that the writer settled.
        assertThat(http.deletes).hasValue(0);

        held.close();
        http.ignoreDelete = true;
        http.deleteStarted = new CountDownLatch(1);
        http.releaseDelete = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var first = executor.submit(() -> gc.reclaimOne(SHUFFLE));
            assertThat(http.deleteStarted.await(10, TimeUnit.SECONDS)).isTrue();
            // Fresh process cannot claim the same in-flight exact disposal.
            assertThat(new ReservedShuffleReclaimer(scope.ledger, http.storage, http.location)
                    .reclaimOne(SHUFFLE)).isFalse();
            http.releaseDelete.countDown();
            assertThatThrownBy(() -> first.get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Exact S3 storage generation is still present after reclaim");
        } finally {
            http.releaseDelete.countDown();
            executor.shutdownNow();
        }
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();  // failed positive-absence confirmation backs off.
        http.ignoreDelete = false;
        scope.ledger.advance(TimeUnit.MINUTES.toMillis(5) + 1);
        assertThat(gc.reclaimOne(SHUFFLE)).isTrue();
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        assertThat(http.storage.statRevision(http.location, replacement).immutableVersionId())
                .isEqualTo(replacement.versionId()).isNotEqualTo(original.versionId());
        scope.settle(late.reservation());
        assertThat(gc.reclaimOne(SHUFFLE)).isTrue();
        assertThat(gc.reclaimOne(SHUFFLE)).isFalse();
        assertThat(http.deletes).hasValue(3);
        assertThat(ledger.acknowledged(unknown)).isEmpty();
        assertThat(http.storage.statRevision(http.location, untracked).immutableVersionId())
                .isEqualTo(untracked.versionId());
        assertThat(http.mutableReads).hasValue(0);
        knownOnlyScope(http);
    }

    private static void knownOnlyScope(ReservedShuffleObjectHttpFixture http) throws Exception {
        var scope = new ReservedShuffleFixture("known-only");
        var ledger = new ShuffleObjectPublications(scope.ledger);
        var objects = new ReservedShuffleObjects(ledger, http.storage, http.location);
        var gc = new ReservedShuffleReclaimer(scope.ledger, http.storage, http.location);
        Slot known = slot(scope, objects, "known");
        objects.submit(known, bytes());
        objects.verifyAndPublish(known);
        scope.settle(known.reservation());
        assertThat(MetaShuffleBatches.recoveryAfter(scope.ledger.read(scope.id).batches())).isZero();
        scope.ledger.retire();
        assertThat(ledger.find(scope.id, known.logical())).isEmpty();
        assertThat(http.deletes).hasValue(3);
        assertThat(gc.reclaimOne(scope.id)).isTrue();
        assertThat(gc.reclaimOne(scope.id)).isFalse();
        assertThat(http.deletes).hasValue(4);
    }

    private static Slot slot(ReservedShuffleFixture scope, ReservedShuffleObjects objects, String suffix) {
        var key = scope.id + "/producer-0/attempt-0/" + suffix;
        return objects.reserve(scope.grant(), scope.id, key, PAYLOAD.length, DIGEST);
    }

    private static ByteArrayInputStream bytes() { return new ByteArrayInputStream(PAYLOAD); }
}
