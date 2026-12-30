package org.pangrova.server.coordinator.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.IndexedRange;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.server.coordinator.http.endpoint.DatasetPublicationMetadataOracle;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exact original report CAS, public byte-range shape, concurrent manifest seal and durable
 * retirement.
 */
final class MetaDatasetPublicationContract extends MetaDatasetExportFixture {
    static void run(Path root, boolean typed) throws Exception {
        var live = new MetaDatasetPublicationContract();
        try {
            live.start(root);
            live.publication(typed);
        } finally {
            live.close();
        }
    }

    private void publication(boolean typed) throws Exception {
        var expires = now.plusSeconds(180);
        var original = declare("dataset", TrainingDatasetReadStrategy.MATERIALIZED, expires);
        var exported = export(original, typed, 2, false);
        var manifest = exported.manifest();
        var key = original.key();
        var intent = original.intent();
        var outputs = exported.outputs();
        assertThat(manifest.rowCount()).isEqualTo(7);
        assertThat(manifest.objectCount()).isEqualTo(2);
        assertThat(TabularExportManifestCodec.verifyAndOrder(manifest, outputs))
                .containsExactlyElementsOf(outputs);
        assertThat(TabularExportManifestCodec.planRange(manifest, outputs, 2, 5))
                .containsExactly(
                        new TabularExportManifestCodec.ObjectRange(outputs.get(0), 2, 3),
                        new TabularExportManifestCodec.ObjectRange(outputs.get(1), 0, 2));
        var owner = store();
        assertThat(owner.publicationCandidates(10, now)).contains(key);
        var before = owner.find(key);
        assertThatThrownBy(
                        () ->
                                owner.markPublished(
                                        key,
                                        manifest,
                                        intent,
                                        ignored -> {
                                            throw new IllegalStateException(
                                                    "Fixture scope rejected");
                                        },
                                        now))
                .hasMessageContaining("Fixture scope rejected");
        assertThat(store().find(key)).isEqualTo(before);
        var validations = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(4);
        try {
            var ready = new CountDownLatch(4);
            var start = new CountDownLatch(1);
            var callers = new ArrayList<Future<TrainingDatasetLifecycleStore.Version>>();
            for (int n = 0; n < 4; n++)
                callers.add(
                        pool.submit(
                                () -> {
                                    var contender = store();
                                    ready.countDown();
                                    if (!start.await(30, TimeUnit.SECONDS))
                                        throw new IllegalStateException(
                                                "metadata poll did not start");
                                    return contender.markPublished(
                                            key,
                                            manifest,
                                            intent,
                                            selected -> {
                                                assertThat(outputs).contains(selected);
                                                validations.incrementAndGet();
                                            },
                                            Instant.now());
                                }));
            assertThat(ready.await(30, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            var published = callers.get(0).get(30, TimeUnit.SECONDS);
            for (var result : callers)
                assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo(published);
            assertThat(validations.get()).isEqualTo(outputs.size());
            assertThat(published.published().orElseThrow().schemaSha256())
                    .isEqualTo(original.definition().outputSchemaSha256())
                    .isNotEqualTo(manifest.schemaSha256());
            DatasetPublicationMetadataOracle.verify(published, manifest);
            assertThat(
                            store().markPublished(
                                            key,
                                            manifest,
                                            intent,
                                            o -> {
                                                throw new AssertionError(
                                                        "Identical replay cannot recheck objects");
                                            },
                                            now))
                    .isEqualTo(published);
        } finally {
            pool.shutdownNow();
        }
        var both = owner.indexedPage(key, manifest, intent, 2, 7, 16, 2, now);
        assertThat(both.stop()).isEqualTo(7);
        assertThat(both.fullObjectBytes()).isEqualTo(16);
        assertThat(both.ranges())
                .containsExactly(
                        new IndexedRange(outputs.get(0), 2, 3),
                        new IndexedRange(outputs.get(1), 0, 4));
        var left = store().indexedPage(key, manifest, intent, 2, 7, 8, 2, now);
        assertThat(left.stop()).isEqualTo(3);
        assertThat(store().indexedPage(key, manifest, intent, left.stop(), 7, 9, 2, now).ranges())
                .containsExactly(new IndexedRange(outputs.get(1), 0, 4));
        var current = store().operation().require(key);
        var ledger = DatasetLedger.decode(current.row());
        assertThat(ledger.publicationCheck).isNull();
        assertThat(ledger.publicationIdentity).isNotBlank();
        // All range consumers must derive the same result from the accepted originals, not a cached
        // local index.
        assertThat(store().indexedPage(key, manifest, intent, 2, 7, 16, 2, now)).isEqualTo(both);
        owner.retire(key, now);
        assertThatThrownBy(() -> owner.indexedPage(key, manifest, intent, 3, 7, 16, 2, now))
                .isInstanceOf(IllegalStateException.class);
        var expired = expires.plusSeconds(1);
        var holds = owner.claimSourceReleases(key, expired);
        assertThat(holds).hasSize(1);
        assertThat(owner.artifactReclaimCandidates(key, 2, expired, Optional.of(manifest)))
                .isEmpty();
        owner.acknowledgeSourceRelease(holds.get(0), expired);
        assertThat(owner.artifactReclaimCandidates(key, 2, expired, Optional.of(manifest)))
                .hasSize(2);
        for (var output : outputs) {
            var receipt =
                    store().artifactReclaimCandidates(key, 1, expired, Optional.of(manifest))
                            .get(0);
            assertThat(receipt.objectId()).isEqualTo(output.objectId());
            assertThat(receipt.exactRevision()).isEqualTo(output.exactRevision());
            var ack = DatasetRetentionPollOracle.observed(receipt);
            assertThat(owner.recordArtifactReclaimed(key, ack, expired)).isFalse();
            assertThat(
                            owner.reserveArtifactReclaim(
                                    key, receipt, ack.evidence().revision(), expired))
                    .isTrue();
            assertThat(store().recordArtifactReclaimed(key, ack, expired)).isTrue();
            var conflicting =
                    new TrainingDatasetLifecycleStore.ArtifactReclaimCompletion(
                            receipt,
                            new ExactObjectReclaimEvidence(
                                    ack.evidence().revision(),
                                    receipt.checksumSha256(),
                                    ack.evidence().observation(),
                                    ExactObjectAbsenceReason.NO_SUCH_KEY));
            assertThat(store().recordArtifactReclaimed(key, conflicting, expired)).isFalse();
            assertThat(owner.recordArtifactReclaimed(key, ack, expired)).isTrue();
        }
        assertThat(store().finishRetirement(key, expired).state())
                .isEqualTo(TrainingDatasetState.RETIRED);
    }
}
