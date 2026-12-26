package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigProviderPolicy;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Set;

/** Independently qualified private immutable catalog config namespace, never a user grant. */
final class CoordinatorMetaCatalogConfigQualification {
    private CoordinatorMetaCatalogConfigQualification() {}

    static Verified current(Path key, Path manifest, Path runningCoordinator, ObjectLocation configuredLocation)
            throws IOException, GeneralSecurityException {
        var proof = VerifiedRoleDeployment.verifiedMetaCatalogConfigProvider(key, manifest, runningCoordinator);
        return require(proof, configuredLocation);
    }

    static Verified require(VerifiedRole proof, ObjectLocation configuredLocation) {
        var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(configuredLocation);
        if (proof.acceptance().role() != TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER
                || !proof.acceptance().cohorts().equals(Set.of("META_CATALOG_CONFIG_V17:" + policy.commitment()))) {
            throw new IllegalArgumentException(
                    "Independent catalog config role differs from actual private provider policy");
        }
        proof.sourceRoleCanonicalPayload();
        proof.sourceRoleSignature();
        proof.sourceRoleSignerPublicKey();
        return new Verified(policy, proof);
    }

    static final class Verified {
        private final CatalogConfigProviderPolicy policy;
        private final VerifiedRole proof;

        private Verified(CatalogConfigProviderPolicy policy, VerifiedRole proof) {
            this.policy = policy;
            this.proof = proof;
        }

        CatalogConfigProviderPolicy policy() { return policy; }
        String acceptanceSha256() { return proof.acceptance().acceptanceSha256(); }
        byte[] signedBody() { return proof.sourceRoleCanonicalPayload(); }
        byte[] signerKey() { return proof.sourceRoleSignerPublicKey(); }
        byte[] signature() { return proof.sourceRoleSignature(); }
    }
}
