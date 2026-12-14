package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Normal typed retained read release mapping, using only test acceptance and registered-inventory fixtures. */
class TrustedOssBlobReadReleaseTest {

    @Test
    void signedReadRoleMapsToOriginalExactWorker(@TempDir Path root) throws Exception {
        var worker = TestWorkerInfoBuilder.active("original-reader", "worker.example.test", 8080, 9090);
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "qualification-fixture",
                "linux-x86_64", "5", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator artifact");
        Path workerArtifact = Files.writeString(root.resolve("worker"), "fixture worker artifact");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture native artifact");
        Path inventory = Files.write(root.resolve("inventory"), worker.capabilityInventory().toByteArray());
        Path report = Files.writeString(root.resolve("report"), "fixture independent OSS retained Blob read");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(workerArtifact),
                digest(nativeArtifact), digest(inventory));
        var statement = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                release, artifacts, "fixture-original-oss-read", digest(report),
                Set.of("LANCE:OSS:RETAINED_BLOB_V1:original-reader"));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(statement.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), statement, signature.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, workerArtifact, nativeArtifact,
                        inventory, report));
        var reader = CoordinatorBootstrap.verifiedOriginalOssBlobReader(verified, worker);
        assertThat(reader.worker()).isSameAs(worker);
        assertThat(reader.qualification().acceptanceEvidenceSha256()).isEqualTo(statement.acceptanceSha256());
        reader.qualification().requireInventory(worker.capabilityInventory());
        var identity = worker.workerExecutionIdentity();
        var peer = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                worker.workerId(), identity.admissionDomainId(), identity.incarnationId());
        var enrollment = new NativeDatasetControlBootstrap.RetainedBlobEnrollment(verified, peer);
        assertThat(enrollment.matches(worker)).isTrue();
        var replacement = TestWorkerInfoBuilder.active("original-reader", "worker.example.test", 8080, 9090,
                TestWorkerInfoBuilder.executionIdentity("replacement"));
        assertThat(enrollment.matches(replacement)).isFalse();
        var roster = new OrdinaryFileDeployment.Roster(1, 8443, java.util.Map.of("a", peer, "b", peer));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> roster.requirePeer(worker.workerId()))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> roster.requirePeer("missing"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static String digest(Path path) throws Exception {
        return java.util.HexFormat.of().formatHex(Sha256Digests.sha256().digest(Files.readAllBytes(path)));
    }
}
