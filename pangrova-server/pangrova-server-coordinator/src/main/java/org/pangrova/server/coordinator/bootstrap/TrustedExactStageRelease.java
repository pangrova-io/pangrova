package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.protocol.storage.ExactStagePreparationQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.Objects;
import java.util.stream.Stream;

/** The deployment owner supplies references and independent preparation evidence, never a public FILE grant. */
@Internal
public record TrustedExactStageRelease(TrustedReleaseEvidence.VerifiedRole verified, FileStorageConfig file,
        FileCapabilityKeys keys) {
    public TrustedExactStageRelease {
        Objects.requireNonNull(verified).exactStageBackendSha256();
        Objects.requireNonNull(file);
        Objects.requireNonNull(keys);
    }

    void requireSameCoordinator(Stream<TrustedReleaseEvidence.VerifiedRole> others) {
        others.forEach(other -> {
            if (!verified.acceptance().release().equals(other.acceptance().release())
                    || !Sha256Digests.equalSha256(verified.observedArtifacts().coordinatorSha256(),
                            other.observedArtifacts().coordinatorSha256())) {
                throw new IllegalArgumentException("Exact FILE preparation requires the same Coordinator release");
            }
        });
    }

    void requireDeployment(CoordinatorBootstrapConfig config) {
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.securityEnabled()
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null
                || config.securityConfig() == null || !config.securityConfig().authenticatesClients()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalStateException("Exact FILE preparation requires an authenticated durable query owner");
        }
    }

    ExactStagePreparationQualification qualification() {
        return new ExactStagePreparationQualification(verified.exactStageBackendSha256(),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }
}
