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
}
