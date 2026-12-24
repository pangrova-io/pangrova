package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.access.StageObjectRetention;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetPagedQualitySliceEvidenceTest {
    @Test
    void realSelectedBytesMatchAcrossDifferentOuterObjectVersionsAndNeverSubstituteRoot() {
        var horizon = Instant.parse("2035-01-01T00:00:00Z");
        byte[] firstBytes = {5, 6, 7};
        byte[] secondBytes = {5, 8, 9};
        var first = root("first", firstBytes, horizon);
        var second = root("second", secondBytes, horizon);
        var original = verified(first, firstBytes);
        var copied = verified(second, secondBytes);
        assertThat(first.members().get(0).objectSha256()).isNotEqualTo(second.members().get(0).objectSha256());
        assertThat(original.verifiedRoster(first).get("first")).isEqualTo(copied.verifiedRoster(second).get("second"));
        assertThatThrownBy(() -> original.verifiedRoster(second)).hasMessageContaining("original retained media root");
    }

    private static DatasetExternalMediaManifest root(String member, byte[] bytes, Instant horizon) {
        var object = new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/" + member, member, bytes.length);
        var declared = new DatasetExternalMediaManifest.DeclaredMember(member, UUID.randomUUID(), Instant.EPOCH,
                "media", UUID.randomUUID(), 1, member, object, Sha256Digests.sha256Hex(bytes), 0, 1);
        return new DatasetExternalMediaManifest("b".repeat(64), horizon,
                List.of(declared.prove(object, declared.objectSha256(), horizon)));
    }

    private static DatasetMediaSliceDigests verified(DatasetExternalMediaManifest root, byte[] bytes) {
        return DatasetMediaSliceDigests.verify(root, (member, window) -> {
            var challenge = new StageObjectRetention.Challenge(
                    member.object(), member.objectSha256(), root.retainThrough().toEpochMilli());
            byte[] selected = Arrays.copyOfRange(bytes, Math.toIntExact(window.offset()),
                    Math.toIntExact(window.offset() + window.length()));
            return new StageObjectRetention.JoinedWindow(challenge, window, selected, Sha256Digests.sha256Hex(selected));
        });
    }
}
