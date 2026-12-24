package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import java.util.Set;

/** Independently qualified private immutable catalog config namespace, never a user grant. */
final class CoordinatorMetaCatalogConfigQualification {
    private static final int MAX_CONFIG_PREFIX_LENGTH = 800;

    private CoordinatorMetaCatalogConfigQualification() {}

    record CatalogConfigProviderPolicy(StorageType provider, String scopeSha256, String keyPrefix) {
        CatalogConfigProviderPolicy {
            if ((provider != StorageType.S3 && provider != StorageType.OSS)
                    || !Sha256Digests.isSha256Hex(scopeSha256) || scopeSha256.matches("0{64}")
                    || keyPrefix == null || keyPrefix.isEmpty() || keyPrefix.length() > MAX_CONFIG_PREFIX_LENGTH
                    || !keyPrefix.matches("[A-Za-z0-9/_.=-]+")
                    || java.util.Arrays.stream(keyPrefix.split("/", -1))
                        .anyMatch(p -> p.isEmpty() || p.equals(".") || p.equals(".."))) {
                throw new IllegalArgumentException(
                        "Catalog config policy must bind an exact private provider namespace");
            }
        }

        static CatalogConfigProviderPolicy fromConfiguredLocation(ObjectLocation location) {
            return new CatalogConfigProviderPolicy(location.profile().type(), location.revisionScopeSha256(),
                    location.baseKey());
        }

        String commitment() {
            try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
                out.write("PANGROVA-META-ORIGINAL-CATALOG-CONFIG-PROVIDER-POLICY-V17\0"
                        .getBytes(StandardCharsets.US_ASCII));
                out.writeByte(provider == StorageType.S3 ? 1 : 2);
                out.write(HexFormat.of().parseHex(scopeSha256));
                out.writeUTF(keyPrefix);
                return Sha256Digests.sha256Hex(bytes.toByteArray());
            } catch (IOException impossible) {
                throw new IllegalStateException("Cannot encode exact catalog config provider policy", impossible);
            }
        }
    }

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
