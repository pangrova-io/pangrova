package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual independent signed metadata-only role handoff; fixture is not production admission evidence. */
class TrustedExternalLanceReleaseBootstrapTest {
    @Test
    void independentlyAcceptedExternalMetadataRoleReachesExistingNativeControl(@TempDir Path directory)
            throws Exception {
        var proof = signed(directory, StorageType.S3, TrustedReleaseRole.LANCE_EXTERNAL_REGISTRATION);
        var ossProof = signed(directory, StorageType.OSS, TrustedReleaseRole.LANCE_OSS_EXTERNAL_REGISTRATION);
        long bytes = 32L * 1024 * 1024;
        var external = new TrustedExternalLanceRegistration(Optional.of(proof), bytes,
                Optional.of(new TrustedExternalLanceRegistration.OssEvidence(ossProof, bytes / 2)));
        var release = new TrustedCoordinatorRelease(Optional.empty(), TrustedDatasetRelease.unavailable(),
                Optional.empty(), TrustedRealtimeEventRelease.unavailable(), Optional.empty(), external);
        var role = external.resolve(release).orElseThrow();
        assertThat(role.observedCoordinatorSha256()).isEqualTo(proof.observedArtifacts().coordinatorSha256());
        assertThat(role.qualification().acceptanceEvidenceSha256()).isEqualTo(proof.acceptance().acceptanceSha256());
        assertThat(role.qualification().nativeInventorySha256()).isEqualTo(proof.observedArtifacts().inventorySha256());
        assertThat(role.totalObservationBytes()).isEqualTo(bytes);
        var ossRole = external.resolveRoles(release).stream().filter(enrollment ->
                enrollment.qualification().storage() == StorageType.OSS).findFirst().orElseThrow();
        assertThat(ossRole.totalObservationBytes()).isEqualTo(bytes / 2);
        var catalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("external_read_root", "s3://fixture/external"), "", Set.of("tenant"));
        var ossCatalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("external_read_root", "oss://fixture/external"), "", Set.of("tenant"));
        try (var control = new NativeDatasetControlBootstrap("fixture-credential", () -> null, () -> null,
                new PGSimpleDataSource(), new JdbcCurrentModelAuthority(), ignored -> "fixture")) {
            var session = metadataSession();
            assertThat(control.forCatalog(catalog).orElseThrow().externalSourceRegistration(session)).isEmpty();
            // The actual role is installed before the format owner is assembled; no actual query or I/O here.
            var dependencies = new ExternalLanceReleaseAuthority.Dependencies(
                    unused -> { throw new AssertionError(); }, () -> { throw new AssertionError(); },
                    unused -> { throw new AssertionError(); }, (unused, tenant) -> { throw new AssertionError(); },
                    unused -> { throw new AssertionError(); });
            role.install(control, Duration.ofMinutes(1), dependencies, Clock.systemUTC());
            assertThat(control.forCatalog(catalog).orElseThrow().externalSourceRegistration(session)).isPresent();
            assertThat(control.forCatalog(ossCatalog).orElseThrow().externalSourceRegistration(session)).isEmpty();
            ossRole.install(control, Duration.ofMinutes(1), dependencies, Clock.systemUTC());
            assertThat(control.forCatalog(ossCatalog).orElseThrow().externalSourceRegistration(session)).isPresent();
            assertThat(control.forCatalog(catalog).orElseThrow().externalSourceRegistration(session)).isPresent();
        }
        assertThat(TrustedExternalLanceRegistration.unavailable().resolve(release)).isEmpty();
        var config = CoordinatorBootstrapConfig.withDefaults("external-fixture", 0);
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(PangrovaConfiguration.fromYaml(Map.of()), config,
                Optional.empty(), Optional.empty(), release).isStarted()).isFalse();
    }

    private static ConnectorSession metadataSession() {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    private static TrustedReleaseEvidence.VerifiedRole signed(Path directory, StorageType storage,
            TrustedReleaseRole role) throws Exception {
        var coordinator = Files.writeString(directory.resolve("coordinator"), "fixture coordinator");
        var worker = Files.writeString(directory.resolve("worker"), "fixture worker");
        var nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native");
        var inventory = Files.writeString(directory.resolve("inventory"), "fixture registered inventory");
        var report = Files.writeString(directory.resolve(storage.name() + "-report"), "positive metadata " + storage);
        var release = new TrustedReleaseEvidence.Release("d".repeat(40), "fixture", "linux-x86_64", "1", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "fixture-external", digest(report), Set.of(storage.name()));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(acceptance.canonicalPayload());
        return TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signer.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                        inventory, report));
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
