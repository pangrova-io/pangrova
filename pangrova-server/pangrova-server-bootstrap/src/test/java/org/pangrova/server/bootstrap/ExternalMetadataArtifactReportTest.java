package org.pangrova.server.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;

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
}
