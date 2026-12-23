package org.pangrova.ai.control.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetExternalMediaManifestTest {
    @Test
    void immutableAccessorsPreserveManagedAndUnmanagedCanonicalDeclarations() {
        var retained = Instant.parse("2031-01-01T00:00:00Z");
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var publication = UUID.fromString("4b537f63-2ec4-4ad0-9b45-b97ba33041ab");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        var member = new DatasetExternalMediaManifest.DeclaredMember("clip-a", stage, retained, "media",
                profile, 7, "media.bin", object, "a".repeat(64), 11, 31);
        var sourceMembers = new ArrayList<>(List.of(member));
        var sourcePublications = new HashMap<String, UUID>();
        sourcePublications.put(member.memberId(), publication);
        var declared = new DatasetExternalMediaManifest.Declaration(sourceMembers, sourcePublications);
        sourceMembers.clear();
        sourcePublications.clear();
        assertThat(declared.members()).containsExactly(member);
        assertThat(declared.managedPublications()).containsEntry(member.memberId(), publication);
        assertThatThrownBy(() -> declared.members().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> declared.managedPublications().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        String managed = CanonicalJsonMapper.writeValueAsStringUnchecked(declared);
        assertThat(managed).contains("\"managedPublications\"", publication.toString());
        assertThat(DatasetExternalMediaManifest.Declaration.readExact(managed)).isEqualTo(declared);

        var unmanaged = new DatasetExternalMediaManifest.Declaration(List.of(member));
        String originalForm = CanonicalJsonMapper.writeValueAsStringUnchecked(unmanaged);
        assertThat(originalForm).doesNotContain("managedPublications");
        assertThat(DatasetExternalMediaManifest.Declaration.readExact(originalForm)).isEqualTo(unmanaged);

        var verified = member.prove(object, member.objectSha256(), retained);
        var copied = new ArrayList<>(List.of(verified));
        var manifest = new DatasetExternalMediaManifest("c".repeat(64), retained, copied);
        copied.clear();
        assertThat(manifest.members()).containsExactly(verified);
        assertThatThrownBy(() -> manifest.members().clear()).isInstanceOf(UnsupportedOperationException.class);
        declared.require(manifest);
    }

    @Test
    void streamedRootMatchesFrozenV1FramingAndRejectsMalformedPageSequences() {
        var retained = Instant.parse("2031-01-01T00:00:00Z");
        var members = java.util.stream.IntStream.range(0, 17)
                .mapToObj(number -> member(number, retained)).toList();
        String definition = "c".repeat(64);
        var original = new DatasetExternalMediaManifest(definition, retained, members);
        // Golden produced independently by the historical 4-byte big-endian field framing.
        assertThat(original.sha256()).isEqualTo("4246fa0e2c6c2a80a64ad817ed7e5560773eb98f2d73be6c26272cf834d9b615");
        var root = new DatasetExternalMediaManifest.RootAccumulator(definition, retained, 17);
        assertThatThrownBy(root::finish).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> root.appendPage(members.subList(0, 7)))
                .isInstanceOf(IllegalArgumentException.class);
        root.appendPage(members.subList(0, 8));
        assertThatThrownBy(() -> root.appendPage(members.subList(7, 15)))
                .isInstanceOf(IllegalArgumentException.class);
        root.appendPage(members.subList(8, 16));
        assertThatThrownBy(() -> root.appendPage(List.of(member(16, retained.minusSeconds(1)))))
                .isInstanceOf(IllegalArgumentException.class);
        root.appendPage(members.subList(16, 17));
        assertThat(root.finish()).isEqualTo(original.sha256());
        assertThatThrownBy(root::finish).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void orderedPageRootStreamsMoreThanTheLegacyInlineRosterWithoutRetainingMembers() {
        var retained = Instant.parse("2031-01-01T00:00:00Z");
        int count = 1_025;
        var root = new DatasetExternalMediaManifest.RootAccumulator("c".repeat(64), retained, count);
        for (int offset = 0; offset < count; offset += DatasetExternalMediaManifest.MAX_PAGE_MEMBERS) {
            var page = java.util.stream.IntStream.range(offset,
                    Math.min(count, offset + DatasetExternalMediaManifest.MAX_PAGE_MEMBERS))
                    .mapToObj(number -> member(number, retained)).toList();
            root.appendPage(page);
        }
        assertThat(root.finish()).isEqualTo("6fdbb0871777659028143d438631f9af3b973f1dbc6554cbad1d06bfa31818f2");
    }

    private static DatasetExternalMediaManifest.Member member(int ordinal, Instant retained) {
        var stage = UUID.fromString("58970be2-1392-412c-86a1-3d6d3d961a24");
        var profile = UUID.fromString("9b4efa82-b028-4acc-872a-2f7a4ad35e8c");
        var object = new ExactObjectRevision(StorageType.S3, "b".repeat(64), "stage/media.bin", "old", 100);
        String id = String.format(java.util.Locale.ROOT, "clip-%06d", ordinal);
        return new DatasetExternalMediaManifest.Member(id, stage, Instant.parse("2031-01-01T00:00:00Z"),
                profile, 7, "media.bin", object, "a".repeat(64), 11, 31, retained);
    }
}
