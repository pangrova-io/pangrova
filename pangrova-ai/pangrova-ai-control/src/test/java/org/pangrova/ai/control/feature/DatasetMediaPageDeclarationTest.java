package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaPageDeclarationTest {
    @Test
    void canonicalLeafMatchesIndependentPythonAndRequiresTheExactRoot() {
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("clip-a", stage,
                Instant.parse("2031-01-01T00:00:00Z"), "media", profile, 7, "media.bin",
                object, "a".repeat(64), 11, 31);
        var page = new DatasetMediaPageDeclaration.Page(0,
                new DatasetExternalMediaManifest.Declaration(List.of(member)), List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 1,
                "2cb318e15fe1fdeae79ad162506bf810d9b83cf7c9c2690cb18d905f5f223ffa");
        assertThat(page.require(header)).isEqualTo(header.rootSha256());
        assertThatThrownBy(() -> page.require(new DatasetMediaPageDeclaration.Header(
                DatasetMediaPageDeclaration.FORMAT, 1, "0".repeat(64))))
                .hasMessageContaining("immutable root");
    }
}
