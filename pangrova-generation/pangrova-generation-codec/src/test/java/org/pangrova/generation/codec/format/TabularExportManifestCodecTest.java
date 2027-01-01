package org.pangrova.generation.codec.format;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TabularExportManifestCodecTest {
    private static final GenerationDependencySet DEPENDENCIES = GenerationDependencySet.sourceSnapshot(
            "cat.db.source", "snapshot-5");
    private static final TabularExportManifestCodec.Identity IDENTITY = new TabularExportManifestCodec.Identity(
            "tenant-1", "training-export", GenerationOutputTypeIds.TABULAR_EXPORT,
            "g-1", "cat.db.source", "snapshot-5", GenerationExecutionKind.EXPORT, DEPENDENCIES,
            GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "pangrova.tabular-export.arrow-stream",
            1, 0, "f".repeat(64), "fixture-writer");
    // Historical publication sorts by Java String order, not Unicode codepoint order.
    private static final GenerationOutput A = output("page-\uD800\uDC00", "object-a", "s3://fixture/a", 11, 3, "a");
    private static final GenerationOutput B = output("page-\uE000", "object-b", "s3://fixture/b", 12, 4, "b");
    private static final GenerationOutput ZERO = output("page-zero", "object-z", "s3://fixture/z", 13, 0, "c");

    @Test
    void retainsHistoricalManifestDigestAndOrderIndependentCounters() {
        var first = TabularExportManifestCodec.summarize(IDENTITY, List.of(A, ZERO, B));
        var second = TabularExportManifestCodec.summarize(IDENTITY, List.of(B, A, ZERO));
        assertThat(first).isEqualTo(second);
        assertThat(first.objectCount()).isEqualTo(3);
        assertThat(first.rowCount()).isEqualTo(7);
        assertThat(first.totalBytes()).isEqualTo(36);
        // Golden independently computed from the original length-prefixed v1 manifest fields.
        assertThat(first.manifestSha256()).isEqualTo("a3d5aa41856a682fffe3d489f1027e515532096838fff5947e6ea0a5aee95b6b");
        assertThat(TabularExportManifestCodec.verifyAndOrder(manifest(first), List.of(B, A, ZERO)))
                .containsExactly(ZERO, A, B);
    }

    @Test
    void mapsRangeToExactImmutableObjectOffsetsAcrossZeroRowsAndBoundaries() {
        var outputs = List.of(B, A, ZERO);
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, outputs));
        assertThat(TabularExportManifestCodec.planRange(manifest, outputs, 2, 6))
                .containsExactly(new TabularExportManifestCodec.ObjectRange(A, 2, 3),
                        new TabularExportManifestCodec.ObjectRange(B, 0, 3));
        assertThat(TabularExportManifestCodec.planRange(manifest, outputs, 3, 7))
                .containsExactly(new TabularExportManifestCodec.ObjectRange(B, 0, 4));
        assertThat(TabularExportManifestCodec.planRange(manifest, outputs, 7, 7)).isEmpty();
        assertThatThrownBy(() -> TabularExportManifestCodec.planRange(manifest, outputs, 0, 8))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesMissingDuplicateOrChangedMetadataRatherThanRecomputingIdentity() {
        var outputs = List.of(A, B, ZERO);
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, outputs));
        var changed = output(A.sourceObjectId(), A.objectId(), A.opaqueUri(), A.sizeBytes(), A.rowCount(), "d");
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(manifest, List.of(B, changed, ZERO)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(manifest, List.of(B, A)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
        var duplicate = output(A.sourceObjectId(), "other", "s3://fixture/other", 11, 3, "a");
        var ambiguous = List.of(A, duplicate);
        var invalidManifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, ambiguous));
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(invalidManifest, ambiguous))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("distinct ordinal-dense");
    }

    @Test
    void exactBackendReceiptIsPartOfPublishedManifestIdentity() {
        var versioned = new GenerationOutput(A.objectId(), A.opaqueUri(), A.objectRole(), A.sourceObjectId(),
                A.ordinal(), A.scope(), A.sizeBytes(), A.rowCount(), A.checksumSha256(),
                A.encryptionKeyRef(), "version-one");
        var first = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(versioned)));
        assertThat(TabularExportManifestCodec.verifyAndOrder(first, List.of(versioned))).containsExactly(versioned);
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(first, List.of(A)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("manifest differs");
    }

    @Test
    void typedReceiptScopeIsCommittedByManifestAndRangeProof() {
        var versioned = new GenerationOutput(A.objectId(), A.opaqueUri(), A.objectRole(), A.sourceObjectId(),
                A.ordinal(), A.scope(), A.sizeBytes(), A.rowCount(), A.checksumSha256(),
                A.encryptionKeyRef(), "version-one");
        var typed = versioned.withExactRevision(new ExactObjectRevision(StorageType.S3, "8".repeat(64),
                "a", "version-one", A.sizeBytes()));
        var substituted = versioned.withExactRevision(new ExactObjectRevision(StorageType.S3, "9".repeat(64),
                "a", "version-one", A.sizeBytes()));
        var oldManifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(versioned)));
        var newManifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(typed)));
        assertThat(newManifest.manifestSha256()).isNotEqualTo(oldManifest.manifestSha256());
        assertThat(TabularExportManifestCodec.verifyAndOrder(oldManifest, List.of(versioned)))
                .containsExactly(versioned);
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(newManifest, List.of(versioned)))
                .hasMessageContaining("manifest differs");
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(newManifest, List.of(substituted)))
                .hasMessageContaining("manifest differs");
        var index = TabularReadIndex.build(newManifest.manifestSha256(), newManifest, List.of(typed));
        var proof = index.proofAt(0);
        var changed = new TabularReadIndex.ProvenSegment(new TabularReadIndex.Segment(0, 0, 3, substituted),
                proof.proof());
        assertThatThrownBy(() -> TabularReadIndex.verify(newManifest.manifestSha256(), index.root(), 1, changed))
                .hasMessageContaining("differs");
    }

    @Test
    void mixedReceiptDomainsPreserveTheExactUnicodeOrderedTranscript() {
        var versioned = new GenerationOutput(A.objectId(), A.opaqueUri(), A.objectRole(), A.sourceObjectId(),
                A.ordinal(), A.scope(), A.sizeBytes(), A.rowCount(), A.checksumSha256(),
                A.encryptionKeyRef(), "version-one").withExactRevision(
                        new ExactObjectRevision(StorageType.S3, "8".repeat(64), "a", "version-one", A.sizeBytes()));
        var zeroVersion = new GenerationOutput(ZERO.objectId(), ZERO.opaqueUri(), ZERO.objectRole(), ZERO.sourceObjectId(),
                ZERO.ordinal(), ZERO.scope(), ZERO.sizeBytes(), ZERO.rowCount(), ZERO.checksumSha256(),
                ZERO.encryptionKeyRef(), "zero-version");
        var summary = TabularExportManifestCodec.summarize(IDENTITY, List.of(B, versioned, zeroVersion));
        // Independently encoded the established length-prefixed v1 and v2 receipt transcripts.
        assertThat(summary.manifestSha256())
                .isEqualTo("27318321dfdf011a0c88e3ede114681f36f53616b9fbd0c47b61dc13655715f4");
        assertThat(TabularExportManifestCodec.verifyAndOrder(manifest(summary), List.of(versioned, B, zeroVersion)))
                .containsExactly(zeroVersion, versioned, B);
        // The generic published-value caller still accepts an unordered list.
        var appendix = Sha256Digests.sha256();
        GenerationRevisionDigest.updateManifest(appendix, List.of(versioned, B, zeroVersion));
        assertThat(HexFormat.of().formatHex(appendix.digest()))
                .isEqualTo("11e0fc997bd3e0fc89757eaedcb7cca2e15354db48a78cebe37171b94e89775f");
    }

    @Test
    void verifiesTheEntireMaximumTrainingManifestIncludingZeroRowObjects() {
        var training = new TabularExportManifestCodec.Identity(IDENTITY.tenantId(),
                "training-dataset/" + "a".repeat(64), IDENTITY.artifactType(), IDENTITY.generation(),
                IDENTITY.sourceId(), IDENTITY.sourceSnapshot(), IDENTITY.executionKind(), IDENTITY.dependencySet(),
                IDENTITY.emptyPartitionPolicy(), IDENTITY.formatId(), IDENTITY.formatMajor(), IDENTITY.formatMinor(),
                IDENTITY.schemaSha256(), IDENTITY.writerBuildId());
        int count = TabularOutputCohortContract.MAX_MANIFEST_OBJECTS;
        var ordered = IntStream.range(0, count).mapToObj(i -> new GenerationOutput(
                "object-" + i, "s3://fixture/object-" + i, "TABULAR_DATA", "page-" + (100_000 + i), 0,
                GenerationOutputScope.WORK_UNIT, 16, i % 2, "a".repeat(64), "", "version-" + i)).toList();
        var reversed = new ArrayList<>(ordered);
        Collections.reverse(reversed);
        var summary = TabularExportManifestCodec.summarize(training, reversed);
        var manifest = manifest(training, summary);
        assertThat(summary.objectCount()).isEqualTo(count);
        assertThat(summary.rowCount()).isEqualTo(count / 2L);
        assertThat(summary.totalBytes()).isEqualTo(count * 16L);
        assertThat(TabularExportManifestCodec.verifyAndOrder(manifest, reversed)).isEqualTo(ordered);
        var oversized = new ArrayList<>(reversed);
        oversized.add(A);
        assertThatThrownBy(() -> TabularExportManifestCodec.verifyAndOrder(manifest, oversized))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("bounded manifest object cohort");
    }

    @Test
    void emptyAndZeroRowGenerationsHaveNoReadableRanges() {
        var empty = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of()));
        assertThat(TabularExportManifestCodec.planRange(empty, List.of(), 0, 0)).isEmpty();
        var zero = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(ZERO)));
        assertThat(TabularExportManifestCodec.planRange(zero, List.of(ZERO), 0, 0)).isEmpty();
    }

    @Test
    void oneVerifiedLayoutProducesTheOriginalRangesAndChargesAcrossEveryPageBoundary() {
        var second = new GenerationOutput("object-a2", "s3://fixture/a2", "TABULAR_DATA", A.sourceObjectId(),
                1, GenerationOutputScope.WORK_UNIT, 17, 5, "d".repeat(64), "");
        var drafts = new java.util.ArrayList<>(List.of(B, second, A, ZERO));
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, drafts));
        var originals = List.copyOf(drafts);
        var layout = TabularExportManifestCodec.verifyLayout(manifest, drafts);
        drafts.clear();
        for (long start = 0; start < manifest.rowCount(); start++) {
            for (long stop = start + 1; stop <= manifest.rowCount(); stop++) {
                for (int count : List.of(1, 2, 8)) {
                    for (long bytes : List.of(17L, 30L, 100L)) {
                        var expected = TabularExportManifestCodec.planPage(manifest, originals, start, stop, bytes, count);
                        var actual = layout.nonemptyRanges(start, stop, bytes, count);
                        assertThat(actual.page()).isEqualTo(expected);
                        assertThat(actual.ranges()).isEqualTo(TabularExportManifestCodec.planRange(
                                manifest, originals, start, expected.stop()));
                    }
                }
            }
        }
        assertThatThrownBy(() -> layout.nonemptyRanges(2, 12, 10, 4))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> layout.nonemptyRanges(0, 0, 100, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void chunkRowsSumAcrossOneWorkUnitAndNextPageChargesWholeObjects() {
        var secondChunk = new GenerationOutput("object-a2", "s3://fixture/a2", "TABULAR_DATA",
                A.sourceObjectId(), 1, GenerationOutputScope.WORK_UNIT, 17, 5, "d".repeat(64), "");
        var outputs = List.of(B, secondChunk, A, ZERO);
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, outputs));
        assertThat(manifest.rowCount()).isEqualTo(12);
        assertThat(TabularExportManifestCodec.verifyAndOrder(manifest, outputs))
                .containsExactly(ZERO, A, secondChunk, B);
        assertThat(TabularExportManifestCodec.planRange(manifest, outputs, 2, 6))
                .containsExactly(new TabularExportManifestCodec.ObjectRange(A, 2, 3),
                        new TabularExportManifestCodec.ObjectRange(secondChunk, 0, 3));
        assertThat(TabularExportManifestCodec.planPage(manifest, outputs, 2, 12, 28, 2))
                .isEqualTo(new TabularExportManifestCodec.Page(8, 28, 2));
        assertThat(TabularExportManifestCodec.planPage(manifest, outputs, 2, 12, 17, 4))
                .isEqualTo(new TabularExportManifestCodec.Page(3, 11, 1));
        assertThat(TabularExportManifestCodec.planPage(manifest, outputs, 8, 12, 12, 1))
                .isEqualTo(new TabularExportManifestCodec.Page(12, 12, 1));
        assertThat(TabularExportManifestCodec.planPage(manifest, outputs, 12, 12, 13, 1))
                .isEqualTo(new TabularExportManifestCodec.Page(12, 13, 1));
        assertThatThrownBy(() -> TabularExportManifestCodec.planPage(manifest, outputs, 2, 12, 10, 4))
                .hasMessageContaining("first range object");
    }

    @Test
    void immutableReadIndexCommitsCanonicalOffsetsAndExactReceiptProofs() {
        var outputs = List.of(B, ZERO, A);
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, outputs));
        var index = TabularReadIndex.build(manifest.manifestSha256(), manifest, outputs);
        assertThat(index).hasSize(2);
        assertThat(index.root()).isEqualTo(TabularReadIndex.build(manifest.manifestSha256(),
                manifest, List.of(A, B, ZERO)).root());
        var first = index.proofAt(0);
        var second = index.proofAt(1);
        assertThat(TabularReadIndex.verify(manifest.manifestSha256(), index.root(), 2, first))
                .isEqualTo(new TabularReadIndex.Segment(0, 0, 3, A));
        assertThat(TabularReadIndex.verify(manifest.manifestSha256(), index.root(), 2, second))
                .isEqualTo(new TabularReadIndex.Segment(1, 3, 7, B));
        assertThatThrownBy(() -> TabularReadIndex.verify("different-binding", index.root(), 2, first))
                .hasMessageContaining("differs");
        assertThatThrownBy(() -> TabularReadIndex.verify(manifest.manifestSha256(), null, 2, first))
                .hasMessageContaining("differs");
        assertThatThrownBy(() -> TabularReadIndex.verify(manifest.manifestSha256(), "invalid-root", 2, first))
                .hasMessageContaining("differs");
        var changed = new TabularReadIndex.ProvenSegment(new TabularReadIndex.Segment(1, 4, 8, B), second.proof());
        assertThatThrownBy(() -> TabularReadIndex.verify(manifest.manifestSha256(), index.root(), 2, changed))
                .hasMessageContaining("differs");
        var wrongProof = new TabularReadIndex.ProvenSegment(first.segment(), second.proof());
        assertThatThrownBy(() -> TabularReadIndex.verify(manifest.manifestSha256(), index.root(), 2, wrongProof))
                .hasMessageContaining("differs");
    }

    @Test
    void readIndexHandlesSingleOddAndAllEmptyCohorts() {
        var one = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(A)));
        var single = TabularReadIndex.build(one.manifestSha256(), one, List.of(A));
        assertThat(single.proofAt(0).proof()).isEmpty();
        assertThat(TabularReadIndex.verify(one.manifestSha256(), single.root(), 1, single.proofAt(0)))
                .isEqualTo(new TabularReadIndex.Segment(0, 0, 3, A));
        var third = output("zz", "object-third", "s3://fixture/third", 14, 5, "d");
        var outputs = List.of(A, B, third);
        var manifest = manifest(TabularExportManifestCodec.summarize(IDENTITY, outputs));
        var odd = TabularReadIndex.build(manifest.manifestSha256(), manifest, outputs);
        assertThat(odd).hasSize(3);
        for (var proven : odd) {
            assertThat(proven.proof()).hasSize(64);
            assertThat(TabularReadIndex.verify(manifest.manifestSha256(), odd.root(), 3, proven))
                    .isEqualTo(proven.segment());
            assertThatThrownBy(() -> TabularReadIndex.verify(manifest.manifestSha256(), odd.root(), 4, proven))
                    .hasMessageContaining("differs");
        }
        var empty = manifest(TabularExportManifestCodec.summarize(IDENTITY, List.of(ZERO)));
        var index = TabularReadIndex.build(empty.manifestSha256(), empty, List.of(ZERO));
        assertThat(index).isEmpty();
        assertThat(index.root()).hasSize(64);
    }

    @Test
    void indexedProofSequenceRetainsTypedMultiSourceManifestAndStableOrderAcrossRepeatedReads() {
        var vector = GenerationDependencySet.sourceSnapshotsWithOutputSchema(
                java.util.Map.of("cat.db.source", "snapshot-5", "paimon.db.sample", "17"), "f".repeat(64));
        var identity = new TabularExportManifestCodec.Identity(IDENTITY.tenantId(), IDENTITY.artifactId(),
                IDENTITY.artifactType(), IDENTITY.generation(), IDENTITY.sourceId(), IDENTITY.sourceSnapshot(),
                IDENTITY.executionKind(), vector, IDENTITY.emptyPartitionPolicy(), IDENTITY.formatId(),
                IDENTITY.formatMajor(), IDENTITY.formatMinor(), IDENTITY.schemaSha256(), IDENTITY.writerBuildId());
        var outputs = IntStream.range(0, 1025)
                .mapToObj(i -> new GenerationOutput("object-" + i, "s3://fixture/result/" + i, "TABULAR_DATA",
                        "partition-" + i, 0, GenerationOutputScope.WORK_UNIT, 17L,
                        i % 4 == 0 ? 0 : i + 1, "a".repeat(64), "", "v" + i)
                        .withExactRevision(new ExactObjectRevision(StorageType.S3, "8".repeat(64),
                                "result/" + i, "v" + i, 17)))
                .toList();
        var manifest = manifest(identity, TabularExportManifestCodec.summarize(identity, outputs));
        var index = TabularReadIndex.build(manifest.manifestSha256(), manifest, outputs);
        var reordered = new ArrayList<>(outputs);
        Collections.reverse(reordered);
        var reopened = TabularReadIndex.build(manifest.manifestSha256(), manifest, reordered);
        assertThat(reopened.root()).isEqualTo(index.root());
        long offset = 0;
        for (var proven : index) {
            var again = reopened.proofAt(proven.segment().index());
            assertThat(proven.segment().start()).isEqualTo(offset);
            assertThat(proven.segment()).isEqualTo(again.segment());
            assertThat(proven.proof()).containsExactly(again.proof());
            assertThat(TabularReadIndex.verify(manifest.manifestSha256(), index.root(), index.segmentCount(), proven))
                    .isEqualTo(proven.segment());
            offset = proven.segment().stop();
        }
        assertThat(offset).isEqualTo(manifest.rowCount());
        var cursor = index.iterator();
        cursor.next();
        assertThatThrownBy(cursor::remove).isInstanceOf(UnsupportedOperationException.class);
    }

    private static GenerationOutput output(String workUnit, String object, String uri, long bytes,
            long rows, String checksum) {
        return new GenerationOutput(object, uri, "TABULAR_DATA", workUnit, 0,
                GenerationOutputScope.WORK_UNIT, bytes, rows, checksum.repeat(64), "");
    }

    private static GenerationManifest manifest(TabularExportManifestCodec.Summary summary) {
        return manifest(IDENTITY, summary);
    }

    private static GenerationManifest manifest(TabularExportManifestCodec.Identity identity,
            TabularExportManifestCodec.Summary summary) {
        return new GenerationManifest(identity.tenantId(), "job", identity.artifactId(), identity.artifactType(),
                identity.generation(), identity.sourceId(), identity.sourceSnapshot(), identity.executionKind(),
                identity.dependencySet(), identity.emptyPartitionPolicy(), identity.formatId(),
                identity.formatMajor(), identity.formatMinor(), identity.schemaSha256(), identity.writerBuildId(),
                summary.manifestUri(), summary.manifestSha256(), summary.objectCount(), summary.rowCount(),
                summary.totalBytes(), Instant.EPOCH);
    }
}
