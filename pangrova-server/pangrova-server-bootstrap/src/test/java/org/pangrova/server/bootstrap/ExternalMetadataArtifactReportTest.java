package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalMetadataArtifactReportTest {
    @TempDir Path directory;

    @Test
    void verifiesTheSameSignedBytesAndKeepsIndependentServiceClosureAndAcceptanceIdentities() throws Exception {
        for (String cohort : new String[] {"ICEBERG_S3", "PAIMON_S3"}) {
            String artifact = "a".repeat(64);
            String closure = "b".repeat(64);
            String qualification = "c".repeat(64);
            var report = directory.resolve(cohort + ".manifest");
            Files.writeString(report, """
                    pangrova-external-metadata-artifact-acceptance-v1
                    cohort=%s
                    plugin_artifact_sha256=%s
                    plugin_closure_sha256=%s
                    qualification_evidence_sha256=%s
                    """.formatted(cohort, artifact, closure, qualification));
            String signedDigest = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(report)));
            var actual = ExternalMetadataArtifactReport.verify(report, cohort, signedDigest);
            assertThat(actual).isEqualTo(
                    new ExternalMetadataArtifactReport.Evidence(cohort, artifact, closure, qualification));
        }
    }

    @Test
    void onlyAnExactSignedIcebergReadClosureReportBindsAnImmutableInventory() throws Exception {
        String artifact = "a".repeat(64);
        String closure = "b".repeat(64);
        String qualification = "c".repeat(64);
        String inventory = "d".repeat(64);
        String content = """
                pangrova-external-iceberg-read-closure-acceptance-v1
                cohort=ICEBERG_OSS
                plugin_artifact_sha256=%s
                plugin_closure_sha256=%s
                qualification_evidence_sha256=%s
                immutable_inventory_sha256=%s
                """.formatted(artifact, closure, qualification, inventory);
        var report = directory.resolve("exact-iceberg-inventory.manifest");
        Files.writeString(report, content);
        String signedDigest = sha(report);
        assertThat(ExternalMetadataArtifactReport.verify(report, "ICEBERG_OSS", signedDigest)
                .immutableInventorySha256()).contains(inventory);
        Files.writeString(report, content.replace(inventory, "e".repeat(64)));
        assertThatThrownBy(() -> ExternalMetadataArtifactReport.verify(report, "ICEBERG_OSS", signedDigest))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        Files.writeString(report, content.replace("ICEBERG_OSS", "PAIMON_OSS"));
        String substitutedCohort = sha(report);
        assertThatThrownBy(() -> ExternalMetadataArtifactReport.verify(report, "PAIMON_OSS", substitutedCohort))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    private static String sha(Path report) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(report)));
    }
}
