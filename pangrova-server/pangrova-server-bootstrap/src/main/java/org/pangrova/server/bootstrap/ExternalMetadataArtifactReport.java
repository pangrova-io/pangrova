package org.pangrova.server.bootstrap;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Typed evidence within the existing independently signed acceptance report digest, for metadata roles only. */
final class ExternalMetadataArtifactReport {
    private static final int MAX_REPORT_BYTES = 4096;
    private static final String DOMAIN = "pangrova-external-metadata-artifact-acceptance-v1";

    private ExternalMetadataArtifactReport() {}

    record Evidence(String cohort, String serviceArtifactSha256, String loaderClosureSha256,
            String qualificationEvidenceSha256) {}

    static Evidence verify(Path original, String cohort, String signedReportSha256)
            throws IOException, GeneralSecurityException {
        if (!Files.isRegularFile(original)) {
            throw new IOException("External metadata qualification requires existing independent report evidence");
        }
        byte[] bytes;
        try (var input = Files.newInputStream(original)) {
            bytes = input.readNBytes(MAX_REPORT_BYTES + 1);
        }
        if (bytes.length == 0 || bytes.length > MAX_REPORT_BYTES) {
            throw new IOException("External metadata artifact report exceeds its original evidence bound");
        }
        var hex = HexFormat.of();
        var actual = MessageDigest.getInstance("SHA-256").digest(bytes);
        if (!MessageDigest.isEqual(actual, hex.parseHex(signedReportSha256))) {
            throw new GeneralSecurityException("External metadata artifact report differs from its signed digest");
        }
        // Decode exactly the same bytes measured above, never a second path read or permissive manifest discovery.
        String value = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        String[] fields = value.split("\n", -1);
        if (fields.length != 6 || !DOMAIN.equals(fields[0]) || !("cohort=" + cohort).equals(fields[1])
                || !fields[5].isEmpty()) {
            throw new GeneralSecurityException("External metadata artifact evidence has a different exact cohort");
        }
        return new Evidence(cohort, digest(fields[2], "plugin_artifact_sha256="),
                digest(fields[3], "plugin_closure_sha256="), digest(fields[4], "qualification_evidence_sha256="));
    }

    private static String digest(String field, String key) throws GeneralSecurityException {
        if (!field.startsWith(key)) {
            throw new GeneralSecurityException("Missing original external metadata evidence field");
        }
        String digest = field.substring(key.length());
        if (!digest.matches("[0-9a-f]{64}")) {
            throw new GeneralSecurityException("External metadata artifact evidence must use canonical SHA-256");
        }
        return digest;
    }
}
