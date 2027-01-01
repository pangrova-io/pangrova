package org.pangrova.shuffle.server;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.shuffle.server.ShuffleObjectPublications.Slot;

import java.io.ByteArrayInputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original S3 SDK calls and a deterministic competing MetaServer inventory cut. */
class ReservedShufflePublicationIntegrationTest {
    private static final String SHUFFLE = "run";
    private static final String LOGICAL = "run/producer-0/attempt-0/data";

    @Test
    void independentPutsPublishAtMostOneVerifiedExactWinner() throws Exception {
        try (var http = new ReservedShuffleObjectHttpFixture()) {
            var scope = new ReservedShuffleFixture(SHUFFLE);
            var ledger = new ShuffleObjectPublications(scope.ledger);
            var objects = new ReservedShuffleObjects(ledger, http.storage, http.location);
            var missing = UUID.randomUUID();
            assertThatThrownBy(() -> objects.reserve(missing, SHUFFLE, LOGICAL, 0,
                    Sha256Digests.sha256Hex(new byte[0]))).isInstanceOf(SecurityException.class);
            // Cross a provider range boundary. A pinned range verifier must never materialize one whole object.
            byte[] data = new byte[8 * 1024 * 1024 + 113];
            java.util.Arrays.fill(data, (byte) 0x49);
            String digest = Sha256Digests.sha256Hex(data);
            Slot a = reserve(scope, objects, LOGICAL, data.length, digest);
            objects.submit(a, new ByteArrayInputStream(data));
            Slot b = reserve(scope, objects, LOGICAL, data.length, digest);
            objects.submit(b, new ByteArrayInputStream(data));
            assertThat(a.physicalKey()).isNotEqualTo(b.physicalKey());
            assertThat(a.path()).doesNotStartWith("run/");
            assertThat(ledger.acknowledged(a).orElseThrow().versionId()).isNotEqualTo(
                    ledger.acknowledged(b).orElseThrow().versionId());
            assertThat(ledger.find(SHUFFLE, LOGICAL)).isEmpty();
            var other = new ReservedShuffleObjects(ledger, http.storage, new ObjectLocation(
                    http.location.profile(), "warehouse/other"));
            assertThatThrownBy(() -> other.submit(a, new ByteArrayInputStream(data)))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> other.reserve(scope.grant(), SHUFFLE, LOGICAL, data.length, digest))
                    .isInstanceOf(SecurityException.class);
            // A newer process cannot retransmit the PUT. It can verify and publish the acknowledged historical id.
            var recoveredLedger = new ShuffleObjectPublications(scope.ledger);
            var restoredB = recoveredLedger.recover(SHUFFLE, b.reservation(), b.id());
            assertThatThrownBy(() -> recoveredLedger.recover(SHUFFLE, a.reservation(), b.id())).isInstanceOf(SecurityException.class);
            var restarted = new ReservedShuffleObjects(recoveredLedger, http.storage, http.location);
            assertThatThrownBy(() -> restarted.submit(a, new ByteArrayInputStream(data)))
                    .isInstanceOfAny(IllegalStateException.class, SecurityException.class);
            var executor = Executors.newFixedThreadPool(2);
            var go = new CountDownLatch(1);
            try {
                var left = executor.submit(() -> { go.await(); return objects.verifyAndPublish(a); });
                var right = executor.submit(() -> { go.await(); return restarted.verifyAndPublish(restoredB); });
                go.countDown();
                assertThat(left.get(30, TimeUnit.SECONDS)).isEqualTo(right.get(30, TimeUnit.SECONDS));
            } finally {
                executor.shutdownNow();
            }
            assertThat(http.ranges).hasValue(4);
            assertThat(scope.stages(ShuffleSubmissions.Phase.PUBLISHED)).isOne();
            assertThat(scope.stages(ShuffleSubmissions.Phase.SUPERSEDED)).isOne();
            var winner = ledger.find(SHUFFLE, LOGICAL).orElseThrow();
            assertThat(winner.slot()).isIn(a, b);

            byte[] different = {6, 9};
            Slot conflict = reserve(scope, objects, LOGICAL, 2, Sha256Digests.sha256Hex(different));
            objects.submit(conflict, new ByteArrayInputStream(different));
            assertThatThrownBy(() -> objects.verifyAndPublish(conflict)).hasMessageContaining("conflicting");
            Slot corrupt = reserve(scope, objects, LOGICAL + "-bad", 2, Sha256Digests.sha256Hex(new byte[]{4, 2}));
            objects.submit(corrupt, new ByteArrayInputStream(different));
            assertThatThrownBy(() -> objects.verifyAndPublish(corrupt)).hasMessageContaining("digest");
            assertThat(ledger.find(SHUFFLE, corrupt.logical())).isEmpty();

            byte[] empty = {};
            String emptyDigest = Sha256Digests.sha256Hex(empty);
            Slot zero = reserve(scope, objects, LOGICAL + "-zero", 0, emptyDigest);
            objects.submit(zero, new ByteArrayInputStream(empty));
            int heads = http.heads.get();
            int ranges = http.ranges.get();
            assertThat(objects.verifyAndPublish(zero).revision().sizeBytes()).isZero();
            assertThat(http.heads).hasValue(heads + 1);
            assertThat(http.ranges).hasValue(ranges);

            Slot uncertain = reserve(scope, objects, LOGICAL + "-lost", 0, emptyDigest);
            http.loseReply = true;
            int writes = http.puts.get();
            assertThatThrownBy(() -> objects.submit(uncertain, new ByteArrayInputStream(empty)))
                    .hasMessageContaining("acknowledged");
            http.loseReply = false;
            assertThatThrownBy(() -> objects.submit(uncertain, new ByteArrayInputStream(empty)))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(http.puts).hasValue(writes + 1);
            assertThat(ledger.acknowledged(uncertain)).isEmpty();
            assertThatThrownBy(() -> objects.verifyAndPublish(uncertain)).hasMessageContaining("acknowledge");
            assertThat(ledger.find(SHUFFLE, uncertain.logical())).isEmpty();

            // Actual producer-prefix grant; no lateral write into another attempt and no upload after takeover.
            UUID grant = scope.grant();
            assertThatThrownBy(() -> objects.reserve(grant, SHUFFLE, "run/producer-0/attempt-1/x", 0, emptyDigest))
                    .isInstanceOf(SecurityException.class);
            Slot late = objects.reserve(grant, SHUFFLE, LOGICAL + "-late", 0, emptyDigest);
            ledger.start(late);
            var ack = http.storage.putReservedRevision(http.location, late.path(), new ByteArrayInputStream(empty),
                    0, null);
            Slot beforeReuse = reserve(scope, objects, LOGICAL + "-reused", 0, emptyDigest);
            objects.submit(beforeReuse, new ByteArrayInputStream(empty));
            scope.ledger.revoke();
            ledger.acknowledge(late, ack);
            assertThat(ledger.acknowledged(late)).contains(ack);
            heads = http.heads.get();
            assertThatThrownBy(() -> objects.verifyAndPublish(late)).isInstanceOf(SecurityException.class);
            assertThat(http.heads).hasValue(heads);
            assertThat(ledger.find(SHUFFLE, late.logical())).isEmpty();
            assertThat(http.mutableReads).hasValue(0);
            scope.ledger.retire();
            assertThat(ledger.find(SHUFFLE, LOGICAL)).isEmpty();
            assertThat(scope.stages(ShuffleSubmissions.Phase.SUBMITTED)).isOne();
            assertThat(ledger.recover(SHUFFLE, late.reservation(), late.id()).admission()).isEqualTo(late.admission());
            var reused = new ReservedShuffleFixture(SHUFFLE);
            var reopened = new ReservedShuffleObjects(new ShuffleObjectPublications(reused.ledger),
                    http.storage, http.location);
            var replacement = reserve(reused, reopened, beforeReuse.logical(), 0, emptyDigest);
            assertThat(replacement.admission().writer()).isEqualTo(beforeReuse.admission().writer());
            assertThat(replacement.admission().fence()).isEqualTo(beforeReuse.admission().fence());
            assertThat(replacement.admission().allocation()).isNotEqualTo(beforeReuse.admission().allocation());
            // Even an erroneous replay of the same reservation id on a new allocation cannot adopt old bytes.
            var inventory = reused.inventory();
            var old = inventory.windows.remove(replacement.reservation());
            inventory.windows.put(beforeReuse.reservation(), old);
            var incoming = ShuffleInventoryCodec.encode(inventory);
            var selected = reused.ledger.read(SHUFFLE);
            assertThatThrownBy(() -> reused.ledger.settle(selected, incoming)).isInstanceOf(SecurityException.class);
            // Inject the same reservation in a new allocation to test the independent incarnation fence.
            reused.ledger.replace(selected, incoming);
            assertThatThrownBy(() -> reopened.verifyAndPublish(beforeReuse))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("different allocation");
            assertThat(ledger.find(SHUFFLE, beforeReuse.logical())).isEmpty();
            ReservedShuffleRetirementScenario.exercise(http);
            assertThat(ledger.acknowledged(late)).contains(ack);
        }
    }

    private static Slot reserve(ReservedShuffleFixture scope, ReservedShuffleObjects objects,
            String key, long size, String sha) {
        return objects.reserve(scope.grant(), SHUFFLE, key, size, sha);
    }
}
