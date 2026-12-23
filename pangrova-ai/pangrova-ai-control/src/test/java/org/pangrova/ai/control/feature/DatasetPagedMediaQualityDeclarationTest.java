package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPagedMediaQualityDeclarationTest {
    @Test
    void timeCommitmentChangesExactPolicyAndLeaf() {
        var thresholds = new FrozenMediaValidatorReport.Thresholds(1_000_000, 1_000_000, 0, 0, 0, 0, 0, 0, 0,
                new FrozenMediaValidatorReport.TimeCoverage(1000, 4000, 1000, 1));
        var plan = new DatasetPagedMediaQualityDeclaration.ValidatorPlan("2".repeat(64), "3".repeat(64), thresholds);
        var observed = new FrozenMediaValidatorReport.Observation("clip-a", "1".repeat(64), true, true, true,
                1, 1, 0, 0, 0, "c", "s", "r", "sc", new FrozenMediaValidatorReport.EventTime(1000, "1".repeat(64)));
        var quality = new DatasetPagedMediaQualityDeclaration.Page(
                List.of(new DatasetPagedMediaQualityDeclaration.Assignment("clip-a", "scene", "TRAIN",
                        List.of(), observed)), List.of());
        var root = DatasetPagedMediaQualityDeclaration.leafSha256(0, 1, quality.canonicalWire());
        assertThat(root).isEqualTo("000f87eadec95b9ceb1cfeb5aa2e990d6b74559726ae43c82eec35f7c98ff82b");
        var header = new DatasetPagedMediaQualityDeclaration.Header(DatasetPagedMediaQualityDeclaration.FORMAT,
                "original", List.of("TRAINING"), Map.of("TRAIN", 1), 1, root, plan);
        assertThat(DatasetPagedMediaQualityDeclaration.policySha256(header))
                .isEqualTo("f0d59b0bdad437169b62ff98c5283661140e093fe527d4bb023b092d3607725e");
    }

    @Test
    void originalAssignmentCommitmentMatchesPythonAndRejectsForeignMedia() {
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("clip-a", stage,
                Instant.parse("2031-01-01T00:00:00Z"), "media", profile, 7, "media.bin",
                object, "a".repeat(64), 11, 31);
        var media = new DatasetMediaPageDeclaration.Page(0,
                new DatasetExternalMediaManifest.Declaration(List.of(member)), List.of());
        var quality = new DatasetPagedMediaQualityDeclaration.Page(
                List.of(new DatasetPagedMediaQualityDeclaration.Assignment("clip-a", "scene", "TRAIN")), List.of());
        var header = new DatasetPagedMediaQualityDeclaration.Header(DatasetPagedMediaQualityDeclaration.FORMAT,
                "original", List.of("TRAINING"), Map.of("TRAIN", 1), 1,
                "20035685310d198521835a5ec72c02aaa5d79838e3fc7587e22d6d78d43cd262");
        assertThat(quality.require(header, media)).isEqualTo(header.rootSha256());
        var wrong = new DatasetPagedMediaQualityDeclaration.Page(
                List.of(new DatasetPagedMediaQualityDeclaration.Assignment("foreign", "scene", "TRAIN")), List.of());
        assertThatThrownBy(() -> wrong.require(header, media)).hasMessageContaining("exact original media page");
    }
}
