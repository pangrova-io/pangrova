package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPagedMediaQualityDeclarationTest {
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
