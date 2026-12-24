package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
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

/** Original trusted deployment evidence, never a storage credential or user grant.
 * The root source owner must independently verify both signatures and its
 * committed provider policy before durable qualification.
 */
final class CoordinatorMetaSourceQualification {
    private static final int COMPLETE_FRAME_ROLES = 15;
    private static final int MAX_FRAME_PREFIX_LENGTH = 800;

    private CoordinatorMetaSourceQualification() {}

    /** Same original configured ObjectLocation route; no user/root URI can grant a namespace. */
    record FramePolicy(StorageType provider, String scopeSha256, String keyPrefix, int purposeMask) {
        FramePolicy {
            if ((provider != StorageType.S3 && provider != StorageType.OSS)
                    || !Sha256Digests.isSha256Hex(scopeSha256) || scopeSha256.equals("0".repeat(64))
                    || keyPrefix == null || keyPrefix.isEmpty() || keyPrefix.length() > MAX_FRAME_PREFIX_LENGTH
                    || !keyPrefix.matches("[A-Za-z0-9/_.=-]+")
                    || java.util.Arrays.stream(keyPrefix.split("/", -1))
                        .anyMatch(p -> p.isEmpty() || p.equals(".") || p.equals(".."))
                    || purposeMask != COMPLETE_FRAME_ROLES) {
                throw new IllegalArgumentException("Source frame policy must explicitly authorize all exact roles");
            }
        }

        static FramePolicy fromConfiguredLocation(ObjectLocation location) {
            return new FramePolicy(location.profile().type(), location.revisionScopeSha256(),
                    location.baseKey(), COMPLETE_FRAME_ROLES);
        }

        /** Same exact Rust FrameProviderPolicy canonical digest, not credentials or provider HEAD. */
        String commitment() {
            try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
                out.write("PANGROVA-META-ORIGINAL-SOURCE-FRAME-PROVIDER-POLICY-V17\0"
                        .getBytes(StandardCharsets.US_ASCII));
                out.writeByte(provider == StorageType.S3 ? 1 : 2);
                out.write(HexFormat.of().parseHex(scopeSha256));
                out.writeByte(purposeMask);
                out.writeUTF(keyPrefix);
                return Sha256Digests.sha256Hex(bytes.toByteArray());
            } catch (IOException impossible) {
                throw new IllegalStateException("Cannot encode exact immutable source provider policy", impossible);
            }
        }
    }

    /** Re-read original independent installed artifact proof at the trusted deployment boundary. */
    static Verified current(Path nativeKey, Path nativeManifest, Path frameKey, Path frameManifest,
            Path runningCoordinator, AcceptedSourceSnapshot source, ObjectLocation configuredFrameLocation,
            boolean retirementEnabled) throws IOException, GeneralSecurityException {
        var nativeRole = VerifiedRoleDeployment.verifiedBlobExtent(nativeKey, nativeManifest, runningCoordinator);
        var frameRole = VerifiedRoleDeployment.verifiedMetaSourceFrameProvider(
                frameKey, frameManifest, runningCoordinator);
        return require(nativeRole, frameRole, source, configuredFrameLocation, retirementEnabled);
    }

    static Verified require(VerifiedRole nativeRole, VerifiedRole frameRole,
            AcceptedSourceSnapshot source, ObjectLocation configuredFrameLocation, boolean retirementEnabled) {
        var nativeAcceptance = nativeRole.acceptance();
        var frameAcceptance = frameRole.acceptance();
        String scope = HexFormat.of().formatHex(LanceBlobExtentProfile.sourceScope(source));
        var policy = FramePolicy.fromConfiguredLocation(configuredFrameLocation);
        String expectedFrameRole = "META_SOURCE_FRAME_V17:" + scope + ":" + policy.commitment();
        if (!retirementEnabled || nativeAcceptance.role() != TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK
                || frameAcceptance.role() != TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER
                || !nativeAcceptance.cohorts().equals(Set.of(LanceBlobExtentQualification.cohort(source)))
                || !frameAcceptance.cohorts().equals(Set.of(expectedFrameRole))
                || !nativeAcceptance.release().equals(frameAcceptance.release())
                || !nativeRole.observedArtifacts().equals(frameRole.observedArtifacts())) {
            throw new IllegalArgumentException("Independent source release and immutable frame provider do not match");
        }
        // Require the original signature object, not a reconstructed DTO.
        nativeRole.sourceRoleCanonicalPayload();
        nativeRole.sourceRoleSignature();
        frameRole.sourceRoleCanonicalPayload();
        frameRole.sourceRoleSignature();
        return new Verified(scope, policy, nativeRole, frameRole);
    }

    static final class Verified {
        private final String stableSourceSha256;
        private final FramePolicy policy;
        private final VerifiedRole nativeRole;
        private final VerifiedRole frameRole;

        private Verified(String stableSourceSha256, FramePolicy policy,
                VerifiedRole nativeRole, VerifiedRole frameRole) {
            this.stableSourceSha256 = stableSourceSha256;
            this.policy = policy;
            this.nativeRole = nativeRole;
            this.frameRole = frameRole;
        }

        String stableSourceSha256() { return stableSourceSha256; }
        FramePolicy policy() { return policy; }
        String nativeAcceptanceSha256() { return nativeRole.acceptance().acceptanceSha256(); }
        String frameAuthoritySha256() { return frameRole.acceptance().acceptanceSha256(); }
        String inventorySha256() { return nativeRole.observedArtifacts().inventorySha256(); }
        byte[] nativeSignedBody() { return nativeRole.sourceRoleCanonicalPayload(); }
        byte[] nativeSignerKey() { return nativeRole.sourceRoleSignerPublicKey(); }
        byte[] nativeSignature() { return nativeRole.sourceRoleSignature(); }
        byte[] frameSignedBody() { return frameRole.sourceRoleCanonicalPayload(); }
        byte[] frameSignerKey() { return frameRole.sourceRoleSignerPublicKey(); }
        byte[] frameSignature() { return frameRole.sourceRoleSignature(); }
    }
}
