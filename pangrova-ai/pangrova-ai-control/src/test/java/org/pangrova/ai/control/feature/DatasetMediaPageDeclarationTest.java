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

    @Test
    void exactPagedSourceAssociationChangesLeafAndMatchesIndependentPython() {
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("clip-a", stage,
                Instant.parse("2031-01-01T00:00:00Z"), "media", profile, 7, "media.bin",
                object, "a".repeat(64), 11, 31);
        var mapped = new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of(), Map.of("clip-a", "cat.raw.a"));
        var page = new DatasetMediaPageDeclaration.Page(0, mapped, List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 1,
                "cd3be09e484db10657a3cfc09180a5d3632eccdfbe24257de10759579cb13b98");
        assertThat(page.require(header)).isEqualTo(header.rootSha256());
        var sources = java.util.Set.of("cat.raw.a", "cat.raw.b");
        DatasetExternalMediaSourceAssociation.requirePage(sources, mapped);
        var changed = new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of(), Map.of("clip-a", "cat.raw.b"));
        assertThatThrownBy(() -> new DatasetMediaPageDeclaration.Page(0, changed, List.of()).require(header))
                .hasMessageContaining("immutable root");
        assertThatThrownBy(() -> DatasetExternalMediaSourceAssociation.requirePage(sources,
                new DatasetExternalMediaManifest.Declaration(List.of(member))))
                .hasMessageContaining("every ordinary member");
        assertThatThrownBy(() -> new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of(), Map.of("clip-a", "cat.raw.a", "extra", "cat.raw.b")))
                .hasMessageContaining("cover every ordinary member");
        assertThatThrownBy(() -> DatasetExternalMediaSourceAssociation.requirePage(sources,
                new DatasetExternalMediaManifest.Declaration(List.of(member), Map.of(),
                        Map.of("clip-a", "outside.raw.source")))).hasMessageContaining("exact original source vector");
        assertThatThrownBy(() -> DatasetExternalMediaSourceAssociation.requirePage(java.util.Set.of(), mapped))
                .hasMessageContaining("Singleton");
        assertThatThrownBy(() -> new DatasetExternalMediaManifest.Declaration(
                List.of(member), Map.of("clip-a", stage), Map.of("clip-a", "cat.raw.a")))
                .hasMessageContaining("cover every ordinary member");
    }

    @Test
    void canonicalMapKeysMatchPythonUtf16AndRetainOriginalControlEscapes() {
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        var time = Instant.parse("2031-01-01T00:00:00Z");
        String first = Character.toString(0xe000);
        String second = Character.toString(0x10000);
        var members = List.of(new DatasetExternalMediaManifest.DeclaredMember(first, stage, time,
                    "media", profile, 7, "x" + Character.toString(11) + "\\u000b", object, "a".repeat(64), 11, 31),
                new DatasetExternalMediaManifest.DeclaredMember(second, stage, time,
                    "media", profile, 7, "media.bin", object, "a".repeat(64), 11, 31));
        var declaration = new DatasetExternalMediaManifest.Declaration(members, Map.of(first, stage, second, profile));
        var page = new DatasetMediaPageDeclaration.Page(0, declaration, List.of());
        var header = new DatasetMediaPageDeclaration.Header(DatasetMediaPageDeclaration.FORMAT, 2,
                "ddf7f59b7a12ebe96aa01e416b6697aa3d5a99a8accaded0cbc85c8c7c5b9874");
        assertThat(page.require(header)).isEqualTo(header.rootSha256());
        assertThat(page.canonicalWire()).contains("\\u000B", "\\\\u000b");
        assertThat(page.canonicalWire().indexOf(second)).isLessThan(page.canonicalWire().indexOf(first));
    }
}
