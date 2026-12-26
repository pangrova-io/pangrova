package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** Exact nonsecret local geometry shared by the independently signed Worker and Coordinator. */
public final class GeneratedInputWitnessDeployment {
    private static final int MAX_SETTINGS_BYTES = 16 * 1024;

    private GeneratedInputWitnessDeployment() {}

    public record Settings(String workerId, String tenant, String root) {
        public Settings {
            if (workerId == null || !workerId.matches("[A-Za-z0-9._-]{1,128}")
                    || tenant == null || tenant.isBlank() || root == null || root.isBlank()) {
                throw new IllegalArgumentException("Generated witness settings require Worker, tenant and root");
            }
            var path = Path.of(root);
            if (!path.isAbsolute() || !path.normalize().equals(path) || !path.toString().equals(root)) {
                throw new IllegalArgumentException("Generated witness root must be its canonical local path");
            }
        }

        /** Canonical configuration digest covered by the independently signed acceptance. */
        public String sha256() {
            var digest = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(digest, "generated-input-witness-local-v1");
            Sha256Digests.updateUtf8Frame(digest, workerId);
            Sha256Digests.updateUtf8Frame(digest, tenant);
            Sha256Digests.updateUtf8Frame(digest, root);
            return java.util.HexFormat.of().formatHex(digest.digest());
        }
    }

    /** Load only the explicit, bounded trusted deployment settings. */
    public static Settings settings(Path path) throws IOException {
        if (!Files.isRegularFile(path)) throw new IOException("Generated witness deployment settings are unavailable");
        try (var input = Files.newInputStream(path)) {
            byte[] bytes = input.readNBytes(MAX_SETTINGS_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SETTINGS_BYTES) {
                throw new IOException("Generated witness deployment settings exceed their bound");
            }
            var mapper = org.pangrova.common.json.JsonMapperFactory.create()
                    .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            var value = mapper.readTree(bytes);
            if (!value.isObject() || value.size() != 3 || !value.path("workerId").isTextual()
                    || !value.path("tenant").isTextual() || !value.path("root").isTextual()) {
                throw new IllegalArgumentException("Generated witness requires the exact deployment fields");
            }
            return new Settings(value.get("workerId").asText(), value.get("tenant").asText(),
                    value.get("root").asText());
        }
    }

    /** Project only the exact independent release proof, never a source/index/ordinary read role. */
    public static GeneratedInputWitnessReadRole role(TrustedReleaseEvidence.VerifiedRole release, Settings settings) {
        release.requireGeneratedInputWitnessLocalRead(settings.sha256());
        return new GeneratedInputWitnessReadRole(settings.workerId(), settings.tenant(), Path.of(settings.root()),
                release.acceptance().acceptanceSha256(), release.observedArtifacts().inventorySha256());
    }
}
