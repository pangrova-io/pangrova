package org.pangrova.server.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Independently signed observation of the exact model loaded for one original generated publication. */
public final class GeneratedAnnModelMeasurement {
    private static final long MAX_VALID_SECONDS = Duration.ofMinutes(15).toSeconds();

    private GeneratedAnnModelMeasurement() {}

    /** Pins the complete observable trust scope, not an application-declared model version alias. */
    public record Scope(String tenant, String catalog, String catalogDeploymentSha256, String source,
            String snapshot, String target, String generatedArtifact, String generation, String manifestSha256,
            String logicalModel, String modelIncarnation, int configurationVersion, String modelDeployment,
            String modelSignatureSha256) {
        public Scope {
            for (String token : List.of(tenant, catalog, source, snapshot, target, generatedArtifact,
                    logicalModel, modelIncarnation, modelDeployment)) {
                if (token.isBlank() || token.length() > 512 || token.codePoints().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException("Generated ANN measurement requires bounded exact identities");
                }
            }
            for (String digest : List.of(catalogDeploymentSha256, generation, manifestSha256, modelSignatureSha256)) {
                if (!Sha256Digests.isSha256Hex(digest)) {
                    throw new IllegalArgumentException("Generated ANN measurement requires exact release digests");
                }
            }
            if (!source.startsWith(catalog + ".") || configurationVersion < 0) {
                throw new IllegalArgumentException("Generated ANN measurement has a different catalog or model epoch");
            }
        }

        /** Exact deterministic operator evidence name; every signed scope component participates. */
        public String evidenceFileName() {
            var digest = Sha256Digests.sha256();
            for (String value : List.of("pangrova.generated-ann.measurement-scope.v1", tenant, catalog,
                    catalogDeploymentSha256, source, snapshot, target, generatedArtifact, generation, manifestSha256,
                    logicalModel, modelIncarnation, Integer.toString(configurationVersion), modelDeployment,
                    modelSignatureSha256)) {
                Sha256Digests.updateUtf8Frame(digest, value);
            }
            return java.util.HexFormat.of().formatHex(digest.digest()) + ".json";
        }
    }

    /** Written only by the independent measurement issuer after observing the serving deployment. */
    public record Report(Scope scope, String loadedModelArtifactSha256, long issuedEpochSecond,
            long expiresEpochSecond, long measurementEpoch, boolean observedServingArtifact) {
        public Report {
            Objects.requireNonNull(scope);
            if (!Sha256Digests.isSha256Hex(loadedModelArtifactSha256) || !observedServingArtifact
                    || issuedEpochSecond <= 0 || expiresEpochSecond <= issuedEpochSecond
                    || expiresEpochSecond - issuedEpochSecond > MAX_VALID_SECONDS || measurementEpoch <= 0) {
                throw new IllegalArgumentException("Generated ANN lacks an exact fresh model artifact observation");
            }
        }
    }

    /** No unsigned report may create a verified measurement. */
    public static Report require(VerifiedRole proof, Scope selected, long currentEpoch,
            String liveInventorySha256, Instant now) throws IOException {
        Report report = read(proof);
        long second = now.getEpochSecond();
        if (currentEpoch != report.measurementEpoch() || !report.scope().equals(selected)
                || second < report.issuedEpochSecond() || second >= report.expiresEpochSecond()
                || !Sha256Digests.equalSha256(liveInventorySha256, proof.observedArtifacts().inventorySha256())) {
            throw new IllegalStateException("Generated ANN measurement is stale or differs from the live exact scope");
        }
        String deployment = selected.modelDeployment().startsWith("sha256:")
                ? selected.modelDeployment().substring("sha256:".length()) : selected.modelDeployment();
        if (!Sha256Digests.equalSha256(deployment, report.loadedModelArtifactSha256())) {
            throw new IllegalStateException("Generated ANN loaded artifact differs from the original deployment");
        }
        return report;
    }

    /** Strict decoding of only bytes already authenticated by the existing release verifier. */
    public static Report read(VerifiedRole proof) throws IOException {
        return org.pangrova.common.json.JsonMapperFactory.create()
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .readValue(proof.generatedAnnModelReport(), Report.class);
    }
}
