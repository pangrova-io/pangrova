package org.pangrova.file.api.importing;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportRowsTest {
    private static final String BACKEND = "b".repeat(64);
    private static final String MIME = "image/png";
    private static final BlobObjectId OBJECT =
            new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5);
    private static final StageImportRows.Target TARGET =
            new StageImportRows.Target("catalog", "schema", "table", "file");

    @Test
    void maximumGovernedBatchEmitsCanonicalOrderAndIsIndependentOfWorkerArrivalOrder() {
        var manifest = manifest(StagePublicationMode.GOVERNED_CONTENT);
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var copies = new ArrayList<StageImportManifest.VerifiedCopy>();
            for (var source : manifest.sources()) {
                copies.add(new StageImportManifest.VerifiedCopy(receipt(source), signer.governedUri(OBJECT, MIME)));
            }
            Set<String> joined = copies.stream().map(copy -> copy.receipt().sourceSha256())
                    .collect(Collectors.toSet());
            var expected = StageImportRows.plan(manifest, copies, joined, TARGET);
            Collections.reverse(copies);
            var actual = StageImportRows.plan(manifest, copies, joined, TARGET);
            assertThat(actual).isEqualTo(expected);
            assertCanonicalRows(manifest, actual);
        }
    }

    @Test
    void maximumExactBatchReplaysTheOriginalRowProjectionAfterKeyRotation() {
        var manifest = manifest(StagePublicationMode.EXACT_VERSIONED);
        var sources = manifest.sources();
        List<StageImportManifest.JoinedExactCopy> joined = IntStream.range(0, sources.size()).mapToObj(index -> {
            var source = sources.get(index);
            var revision = new ManagedFileRevision(new UUID(0, index + 1), OBJECT, MIME,
                    new ExactObjectRevision(StorageType.S3, BACKEND, source.relativePath(), "version", OBJECT.size()));
            return new StageImportManifest.JoinedExactCopy(receipt(source), revision);
        }).toList();
        var originalGeneration = new UUID(1, 1);
        var nextGeneration = new UUID(1, 2);
        var secrets = Map.of(originalGeneration, secret((byte) 1), nextGeneration, secret((byte) 2));
        try (var original = ManagedFileCapabilityKeyring.resolve(originalGeneration, secrets, value -> value);
                var rotated = ManagedFileCapabilityKeyring.resolve(nextGeneration, secrets, value -> value)) {
            var emitted = StageImportRows.exactPlan(manifest, joined, original, TARGET);
            var frozen = StageImportRows.freezeExactRows(emitted, original);
            var reversed = new ArrayList<>(joined);
            Collections.reverse(reversed);
            assertCanonicalRows(manifest, emitted);
            assertThat(StageImportRows.replayExactPlan(manifest, reversed, frozen, rotated, TARGET)).isEqualTo(emitted);
        }
    }

    @Test
    void indexedBatchKeepsDuplicateAndCompletenessChecks() {
        var source = new StageImportManifest.Source("asset.png", "v1", "", OBJECT.size());
        var manifest = manifest(StagePublicationMode.GOVERNED_CONTENT, List.of(source));
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var copy = new StageImportManifest.VerifiedCopy(receipt(source), signer.governedUri(OBJECT, MIME));
            var expected = Set.of(source.sha256());
            assertThatThrownBy(() -> StageImportRows.plan(manifest, List.of(copy, copy), expected, TARGET))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Duplicate Stage receipt");
            assertThatThrownBy(() -> StageImportRows.plan(manifest, List.of(), Set.of(), TARGET))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("requires all exact joined sources");
        }
    }

    private static void assertCanonicalRows(StageImportManifest manifest, StageImportRows.Plan plan) {
        assertThat(plan.expectedRows()).isEqualTo(StageImportManifest.MAX_SOURCES);
        assertThat(plan.rows().stream().map(StageImportRows.FileRow::sourceSha256).toList())
                .containsExactlyElementsOf(manifest.sources().stream().map(StageImportManifest.Source::sha256).toList());
        assertThat(plan.sqlSha256()).isEqualTo(Sha256Digests.sha256Hex(plan.sql()));
    }

    private static StageImportManifest.CopyReceipt receipt(StageImportManifest.Source source) {
        return new StageImportManifest.CopyReceipt(source.sha256(), OBJECT, BACKEND, MIME);
    }

    private static StageImportManifest manifest(StagePublicationMode mode) {
        var sources = IntStream.range(0, StageImportManifest.MAX_SOURCES)
                .mapToObj(index -> new StageImportManifest.Source("asset-" + index + ".png", "v1", "", OBJECT.size()))
                .toList();
        return manifest(mode, sources);
    }

    private static StageImportManifest manifest(StagePublicationMode mode, List<StageImportManifest.Source> sources) {
        return new StageImportManifest(new UUID(0, 1), "tenant", "alice", "execution", new UUID(0, 2),
                Instant.EPOCH, "profile", new UUID(0, 3), 1, "table", BACKEND, mode, Instant.EPOCH, sources);
    }

    private static String secret(byte fill) {
        byte[] bytes = new byte[32];
        Arrays.fill(bytes, fill);
        return Base64.getEncoder().encodeToString(bytes);
    }
}
