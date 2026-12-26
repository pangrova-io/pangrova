package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogConfigProviderPolicy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Genuine original local Ed25519 acceptance fixtures, not cloud release certification. */
class CoordinatorMetaSourceQualificationTest {
    @Test
    void exactSharedFramePolicyGolden() {
        var policy = new CoordinatorMetaSourceQualification.FramePolicy(StorageType.S3,
                "22".repeat(32), "private/source-frames", 15);
        assertThat(policy.commitment()).isEqualTo("aca4b029511deff89373501b43f8bfa65ff9bb28d944f68e145f10cbe47333d9");
        assertThatThrownBy(() -> new CoordinatorMetaSourceQualification.FramePolicy(StorageType.S3,
                "0".repeat(64), "private/source-frames", 15)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void twoIndependentSignedProviderRolesBindExactOriginalSource(@TempDir Path root) throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            Path dir = Files.createDirectory(root.resolve(provider.name()));
            String scheme = provider == StorageType.S3 ? "s3" : "oss";
            var source = source("tenant-a", scheme);
            var location = location(provider, scheme, "private/source-frames");
            var policy = CoordinatorMetaSourceQualification.FramePolicy.fromConfiguredLocation(location);
            String stable = HexFormat.of().formatHex(LanceBlobExtentProfile.sourceScope(source));
            var release = new TrustedReleaseEvidence.Release("e".repeat(40), "fixture", "linux-x86_64", "49", "1");
            var fixture = new Fixture(dir, release);
            var nativeProof = fixture.signed("native-role", TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK,
                    LanceBlobExtentQualification.cohort(source));
            var frameProof = fixture.signed("frame-role", TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER,
                    "META_SOURCE_FRAME_V17:" + stable + ":" + policy.commitment());
            var accepted = CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    frameProof.key(), frameProof.manifest(), fixture.coordinator, source, location, true);
            assertThat(accepted.stableSourceSha256()).isEqualTo(stable);
            assertThat(accepted.policy()).isEqualTo(policy);
            assertThat(accepted.nativeSignedBody()).containsExactly(nativeProof.body());
            assertThat(accepted.nativeSignature()).containsExactly(nativeProof.signature());
            assertThat(accepted.nativeSignerKey()).containsExactly(nativeProof.rawKey());
            assertThat(accepted.frameSignedBody()).containsExactly(frameProof.body());
            assertThat(accepted.frameSignature()).containsExactly(frameProof.signature());
            assertThat(accepted.frameSignerKey()).containsExactly(frameProof.rawKey());
            assertThatThrownBy(() -> CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    frameProof.key(), frameProof.manifest(), fixture.coordinator, source,
                    location(provider, scheme, "foreign/frames"), true)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    frameProof.key(), frameProof.manifest(), fixture.coordinator, source("tenant-b", scheme),
                    location, true)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    frameProof.key(), frameProof.manifest(), fixture.coordinator, source,
                    location, false)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    nativeProof.key(), frameProof.manifest(), fixture.coordinator, source,
                    location, true)).isInstanceOf(GeneralSecurityException.class);
            Files.writeString(frameProof.report(), "changed independent original provider report");
            assertThatThrownBy(() -> CoordinatorMetaSourceQualification.current(nativeProof.key(), nativeProof.manifest(),
                    frameProof.key(), frameProof.manifest(), fixture.coordinator, source,
                    location, true)).isInstanceOf(GeneralSecurityException.class);
        }
    }

    @Test
    void independentlyVerifiedCatalogProviderIsNotAFrameRole(@TempDir Path root) throws Exception {
        var golden = new CatalogConfigProviderPolicy(
                StorageType.S3, "44".repeat(32), "private/catalog-config");
        assertThat(golden.commitment()).isEqualTo(
                "9f0967a7dde3d615adef75d8ec2263d669a0a06b1571592f48da0330a3e8583e");

        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            Path dir = Files.createDirectory(root.resolve(provider.name()));
            String scheme = provider == StorageType.S3 ? "s3" : "oss";
            var location = location(provider, scheme, "private/catalog-config");
            var policy = CatalogConfigProviderPolicy
                    .fromConfiguredLocation(location);
            var release = new TrustedReleaseEvidence.Release("e".repeat(40), "fixture", "linux-x86_64", "49", "1");
            var fixture = new Fixture(dir, release);
            var proof = fixture.signed("config-role", TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER,
                    "META_CATALOG_CONFIG_V17:" + policy.commitment());
            var verified = CoordinatorMetaCatalogConfigQualification.current(
                    proof.key(), proof.manifest(), fixture.coordinator, location);
            assertThat(verified.policy()).isEqualTo(policy);
            assertThat(verified.signedBody()).containsExactly(proof.body());
            assertThat(verified.signature()).containsExactly(proof.signature());
            assertThat(verified.signerKey()).containsExactly(proof.rawKey());
            var wrong = fixture.signed("frame-role", TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER,
                    "META_SOURCE_FRAME_V17:" + "aa".repeat(32) + ":" + "bb".repeat(32));
            assertThatThrownBy(() -> CoordinatorMetaCatalogConfigQualification.current(
                    wrong.key(), wrong.manifest(), fixture.coordinator, location))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> CoordinatorMetaCatalogConfigQualification.current(
                    proof.key(), proof.manifest(), fixture.coordinator, location(provider, scheme, "foreign/config")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static AcceptedSourceSnapshot source(String tenant, String scheme) {
        String id = "a".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lance", "catalog-incarnation", 1),
                tenant, "table-id", 1, scheme + "://bucket/table", 1, "_pangrova/prepared/" + id + ".manifest",
                new byte[32], new byte[32], 10, "V2", id, 1, "b".repeat(64));
    }

    private static ObjectLocation location(StorageType provider, String scheme, String prefix) {
        return ObjectLocation.forRoot("source-frames", provider, scheme + "://bucket/" + prefix,
                "https://fixture.invalid", "region", Map.of(), Map.of());
    }

    private record Proof(Path key, Path manifest, Path report, byte[] body, byte[] signature, byte[] rawKey) {}

    private static final class Fixture {
        private final Path root;
        private final TrustedReleaseEvidence.Release release;
        private final TrustedReleaseEvidence.Artifacts artifacts;
        private final Path coordinator;
        private final Path worker;
        private final Path nativeArtifact;
        private final Path inventory;

        private Fixture(Path root, TrustedReleaseEvidence.Release release) throws Exception {
            this.root = root;
            this.release = release;
            coordinator = Files.writeString(root.resolve("coordinator"), "original coordinator");
            worker = Files.writeString(root.resolve("worker"), "original worker");
            nativeArtifact = Files.writeString(root.resolve("native"), "original native");
            inventory = Files.writeString(root.resolve("inventory"), "original inventory");
            artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                    digest(nativeArtifact), digest(inventory));
        }

        private Proof signed(String name, TrustedReleaseRole role, String cohort) throws Exception {
            Path report = Files.writeString(root.resolve(name + ".report"), "test-only exact acceptance " + name);
            var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, name, digest(report),
                    Set.of(cohort));
            var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            byte[] encoded = keys.getPublic().getEncoded();
            Path key = Files.write(root.resolve(name + ".key"), encoded);
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keys.getPrivate());
            byte[] body = acceptance.canonicalPayload();
            signer.update(body);
            byte[] signature = signer.sign();
            Path manifest = root.resolve(name + ".json");
            JsonMapperFactory.create().writeValue(manifest.toFile(), Map.of("version", 1, "release", release,
                    "workerArtifact", worker.toString(), "nativeLibrary", nativeArtifact.toString(),
                    "registeredWorkerInventory", inventory.toString(), "proofs", List.of(Map.of(
                            "acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signature),
                            "report", report.toString()))));
            return new Proof(key, manifest, report, body, signature,
                    java.util.Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length));
        }
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
