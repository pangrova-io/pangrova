package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.protocol.v2.PaimonFilesReadContext;
import org.pangrova.protocol.v2.PinnedMetadataObject;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonFilesEvidenceTest {
    @Test
    void matchesVersionOneForUnicodeEmptyAndLargeMultiManifestTranscripts() {
        var snapshot = PinnedMetadataObject.newBuilder().setUri("file:/表").setLength(12).build();
        var ctx = PaimonFilesReadContext.newBuilder().setSnapshot(snapshot).addFiles(
                PaimonFilesReadContext.FileSelection.newBuilder().setFileUri("m".repeat(131073))).build();
        var manifest = new PaimonFilesTableHandle.Manifest("file:/数据", 19, "a".repeat(64), 1, ctx);
        for (var manifests : List.of(List.<PaimonFilesTableHandle.Manifest>of(), List.of(manifest),
                List.of(manifest, manifest))) {
            var hex = HexFormat.of();
            var legacy = new StringBuilder("pangrova-paimon-files-v1\0uuid\0file:/数据\0")
                    .append(hex.formatHex(snapshot.toByteArray()));
            for (var source : manifests) {
                legacy.append('\0').append(source.uri()).append('\0').append(source.sha256()).append('\0')
                        .append(hex.formatHex(source.context().toByteArray()));
            }
            assertThat(PaimonFilesEvidence.identity("uuid", "file:/数据", manifests, snapshot))
                    .isEqualTo(Sha256Digests.sha256Hex(legacy.toString()));
        }
    }
}
