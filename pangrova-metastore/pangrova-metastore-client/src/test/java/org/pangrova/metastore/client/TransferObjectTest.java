package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TransferObjectTest {
    private static final String SCOPE = "11".repeat(32);
    private static final String CONTENT = "22".repeat(32);

    @Test
    void exactTransferPreservesVersionAndRejectsAnotherPhysicalTarget() throws IOException {
        var target = new TransferTarget(StorageType.S3, SCOPE, "private/frame", 7, CONTENT);
        var restored = TransferTarget.decode(target.canonicalBytes(7), 7);
        var version = new ExactObjectRevision(StorageType.S3, SCOPE, "private/frame", "version-one", 7);
        var original = new TransferObject(version, CONTENT);
        assertThat(restored).isEqualTo(target);
        assertThat(TransferObject.recorded(restored, "version-one")).isEqualTo(original);
        assertThat(TransferObject.recorded(restored, "version-two")).isNotEqualTo(original);
        byte[] encoded = SourceCatalogIntentCodec.encode(original::encodeTo);
        assertThat(TransferObject.decode(encoded, 7)).isEqualTo(original);
        restored.requireMatches(original, 7);
        assertThatThrownBy(() -> restored.requireMatches(original, 6)).isInstanceOf(IllegalArgumentException.class);
        var changed = new TransferObject(version, "44".repeat(32));
        assertThatThrownBy(() -> restored.requireMatches(changed, 7)).isInstanceOf(IllegalArgumentException.class);
        var foreign = new TransferTarget(StorageType.S3, "33".repeat(32), "private/frame", 7, CONTENT);
        assertThatThrownBy(() -> foreign.requireMatches(original, 7)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TransferObject.recorded(restored, "null"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(original.toString()).doesNotContain(SCOPE, CONTENT, version.versionId());
        assertThat(restored.toString()).doesNotContain(SCOPE, CONTENT, version.objectKey());
    }
}
