package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.IndexedRange;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.feature.TrainingDatasetRetentionMaintenance;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaDatasetRetentionIntegrationTest extends MetaDatasetExportFixture {
    private final List<String> acknowledged = new ArrayList<>();
    private final List<List<String>> pages = new ArrayList<>();

    @Test
    void publishedZeroRowObjectHasAnExactReclaimReceipt() throws Exception {
        var selected = declare("empty_training", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(60));
        var published = export(selected, true, 1, true);
        var key = selected.key();
        var intent = selected.intent();
        var manifest = published.manifest();
        assertThat(manifest.rowCount()).isZero();
        var lifecycle = store();
        lifecycle.markPublished(key, manifest, intent,
                output -> assertThat(published.outputs()).containsExactly(output), now);
        var reopened = store();
        var schema = reopened.emptyResultSchema(key, manifest, intent, now);
        var ipc = java.util.Base64.getDecoder().decode(schema.ipcBase64());
        assertThat(schema.logicalSchemaSha256()).isEqualTo(selected.definition().outputSchemaSha256());
        assertThat(schema.ipcSha256()).isEqualTo(Sha256Digests.sha256Hex(ipc));
        assertThat(org.pangrova.protocol.arrow.SchemaOnlyIpc.open(ipc, 1024 * 1024)).isEqualTo(fixtureArrowSchema());
        var expired = now.plusSeconds(61);
        assertThatThrownBy(() -> reopened.emptyResultSchema(key, manifest, intent, expired))
                .isInstanceOf(IllegalStateException.class);
        lifecycle.retire(key, expired);
        var claims = lifecycle.claimSourceReleases(key, expired);
        assertThat(claims).hasSize(1);
        lifecycle.acknowledgeSourceRelease(claims.get(0), expired);
        assertThatThrownBy(() -> reopened.emptyResultSchema(key, manifest, intent, now))
                .isInstanceOf(IllegalStateException.class);
        var receipts = lifecycle.artifactReclaimCandidates(key, 1, expired, Optional.of(manifest));
        assertThat(receipts).hasSize(1);
        var receipt = receipts.get(0);
        var revision = published.outputs().get(0).exactRevision().orElseThrow();
        assertThat(receipt.exactRevision()).contains(revision);
        var proof = DatasetRetentionPollOracle.observed(receipt);
        assertThat(lifecycle.recordArtifactReclaimed(key, proof, expired)).isFalse();
        assertThat(lifecycle.reserveArtifactReclaim(key, receipt, revision, expired)).isTrue();
        assertThat(reopened.recordArtifactReclaimed(key, proof, expired)).isTrue();
        assertThat(lifecycle.finishRetirement(key, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
    }

    @Test
    void scheduledReclaimChecksFourOf257OriginalsAndResumesAtDurableDueTime() throws Exception {
        var selected = declare("bounded_training", TrainingDatasetReadStrategy.MATERIALIZED, now.plusSeconds(60));
        var exported = export(selected, true, 257, false);
        var key = selected.key();
        var lifecycle = store();
        var manifest = exported.manifest();
        lifecycle.markPublished(key, manifest, selected.intent(),
                output -> assertThat(exported.outputs()).contains(output), now);
        verifyOrdinaryBoundedIndexedRanges(lifecycle, key, manifest, selected.intent(), exported.outputs(), now);
        var expected = exported.outputs().stream().map(GenerationOutput::objectId).toList();
        assertThat(poll(now, true)).isFalse();
        assertThat(pages).isEmpty();

        var expired = now.plusSeconds(61);
        assertThat(poll(expired, true)).isTrue();
        assertThat(acknowledged).containsExactlyElementsOf(expected.subList(0, 4));
        assertThat(poll(expired, true)).isFalse();
        assertThat(pages).hasSize(1);
        assertThat(poll(expired.plusSeconds(1), false)).isFalse();
        assertThat(pages.get(1)).containsExactlyElementsOf(expected.subList(4, 8));
        assertThat(poll(expired.plusSeconds(900), true)).isFalse();
        assertThat(pages).hasSize(2);
        assertThat(acknowledged).hasSize(4);

        var due = expired.plusSeconds(901);
        for (int before = 4; before < 257; before += 4) {
            int stop = Math.min(before + 4, 257);
            assertThat(poll(due, true)).isEqualTo(stop < 257);
            assertThat(pages.get(pages.size() - 1)).containsExactlyElementsOf(expected.subList(before, stop));
            assertThat(acknowledged).containsExactlyElementsOf(expected.subList(0, stop));
            due = due.plusSeconds(1);
        }
        assertThat(store().find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(poll(due, true)).isFalse();
        assertThat(pages).hasSize(66);
        assertThat(acknowledged).containsExactlyElementsOf(expected);
    }

    // Reopen both owners per pass. The next due time must survive losing the previous poller.
    private boolean poll(Instant at, boolean available) {
        var lifecycle = store();
        var exports = lifecycle.exports();
        return new TrainingDatasetRetentionMaintenance(lifecycle, exports.jobs(),
                (version, claims) -> claims.forEach(claim -> lifecycle.acknowledgeSourceRelease(claim, at)),
                version -> exports.manifest().apply(version).orElseThrow(),
                (version, receipts, ack) -> {
                    assertThat(receipts).isNotEmpty().hasSizeLessThanOrEqualTo(4);
                    pages.add(receipts.stream().map(TrainingDatasetLifecycleStore.ArtifactReclaim::objectId).toList());
                    for (var receipt : receipts) {
                        var completion = DatasetRetentionPollOracle.observed(receipt);
                        assertThat(lifecycle.reserveArtifactReclaim(version.definition().key(), receipt,
                                receipt.exactRevision().orElseThrow(), at)).isTrue();
                        if (!available) throw new IllegalStateException("Exact storage temporarily unavailable");
                        ack.accept(completion);
                        acknowledged.add(receipt.objectId());
                    }
                }, Clock.fixed(at, ZoneOffset.UTC)).poll();
    }

    private static void verifyOrdinaryBoundedIndexedRanges(TrainingDatasetLifecycleStore lifecycle,
            Key key, GenerationManifest manifest, Intent intent, List<GenerationOutput> expected, Instant now) {
        // A single original among 257 must not fetch unrelated future receipts.
        var single = lifecycle.indexedPage(key, manifest, intent, 128, 129, 257, 256, now);
        assertThat(single.stop()).isEqualTo(129);
        assertThat(single.fullObjectBytes()).isOne();
        assertThat(single.ranges()).containsExactly(new IndexedRange(expected.get(128), 0, 1));

        // Preserve both the original object-count lookahead and byte-budget boundary.
        var first = lifecycle.indexedPage(key, manifest, intent, 127, 132, 257, 2, now);
        assertThat(first.stop()).isEqualTo(129);
        assertThat(first.ranges()).containsExactly(new IndexedRange(expected.get(127), 0, 1),
                new IndexedRange(expected.get(128), 0, 1));
        var second = lifecycle.indexedPage(key, manifest, intent, first.stop(), 132, 2, 256, now);
        assertThat(second.stop()).isEqualTo(131);
        assertThat(second.fullObjectBytes()).isEqualTo(2);
        assertThat(second.ranges()).containsExactly(new IndexedRange(expected.get(129), 0, 1),
                new IndexedRange(expected.get(130), 0, 1));
        var last = lifecycle.indexedPage(key, manifest, intent, second.stop(), 132, 257, 256, now);
        assertThat(last.stop()).isEqualTo(132);
        assertThat(last.ranges()).containsExactly(new IndexedRange(expected.get(131), 0, 1));

        // A complete ordinary range still consumes exactly the same two bounded pages.
        var full = lifecycle.indexedPage(key, manifest, intent, 0, 257, 257, 256, now);
        assertThat(full.stop()).isEqualTo(256);
        assertThat(full.fullObjectBytes()).isEqualTo(256);
        assertThat(full.ranges().stream().map(IndexedRange::output).toList())
                .containsExactlyElementsOf(expected.subList(0, 256));
        var tail = lifecycle.indexedPage(key, manifest, intent, full.stop(), 257, 257, 256, now);
        assertThat(tail.stop()).isEqualTo(257);
        assertThat(tail.ranges()).containsExactly(new IndexedRange(expected.get(256), 0, 1));
    }
}
