package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityKind;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.ExecutionPlacement;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement.Report;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement.Scope;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Acceptance;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Artifacts;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Release;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Synthetic independent signatures over fixture artifacts only; not real loaded model or Native qualification. */
class CoordinatorGeneratedAnnMeasurementRootsTest {
    private static final long EPOCH = 17;

    @Test
    void independentOriginalRootsCoexistWithoutEvidenceFallback(@TempDir Path root) throws Exception {
        var fixture = new Fixture(root);
        var first = scope("tenant-1", "42", "c");
        var second = scope("tenant-2", "43", "f");
        var sameTenant = scope("tenant-1", "44", "7");
        assertThat(first.evidenceFileName()).isEqualTo(fileName(first));
        assertThat(second.evidenceFileName()).isEqualTo(fileName(second)).isNotEqualTo(first.evidenceFileName());
        var firstReport = fixture.issue(first);
        var secondReport = fixture.issue(second);
        var sameTenantReport = fixture.issue(sameTenant);
        var build = BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef();
        var singleton = fixture.deployment(fixture.release(first));
        assertThat(singleton.require(first, build, fixture.live())).isEqualTo(firstReport);
        assertThatThrownBy(() -> singleton.require(second, build, fixture.live()))
                .hasMessageContaining("stale or differs");
        var scoped = fixture.deployment(fixture.releases);
        assertThat(scoped.require(first, build, fixture.live())).isEqualTo(firstReport);
        assertThat(scoped.require(second, build, fixture.live())).isEqualTo(secondReport);
        assertThat(scoped.require(sameTenant, build, fixture.live())).isEqualTo(sameTenantReport);
        assertThatThrownBy(() -> scoped.require(first, build, List.of())).hasMessageContaining("No live published");
        assertThat(scoped.require(first, build, fixture.live())).isEqualTo(firstReport);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var one = executor.submit(() -> scoped.require(first, build, fixture.live()));
            var two = executor.submit(() -> scoped.require(second, build, fixture.live()));
            assertThat(one.get(15, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(firstReport);
            assertThat(two.get(15, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(secondReport);
        } finally {
            executor.shutdownNow();
        }
        var missing = scope("tenant-1", "99", "b");
        assertThatThrownBy(() -> scoped.require(missing, build, fixture.live())).isInstanceOf(IllegalStateException.class);
        // Authentic but unrelated signed evidence cannot stand in for the selected exact scope.
        Files.copy(fixture.release(second), fixture.release(missing));
        assertThatThrownBy(() -> scoped.require(missing, build, fixture.live()))
                .hasMessageContaining("stale or differs");
        var alias = scope("tenant-3", "44", "1");
        Files.createSymbolicLink(fixture.release(alias), fixture.release(first));
        assertThatThrownBy(() -> scoped.require(alias, build, fixture.live())).isInstanceOf(IllegalStateException.class);
        // Even a correctly signed file for the requested identity cannot be admitted through a scope symlink.
        var third = scope("tenant-3", "45", "2");
        fixture.issue(third);
        var thirdManifest = Files.move(fixture.release(third), fixture.reports.resolve("third-manifest.json"));
        Files.createSymbolicLink(fixture.release(third), thirdManifest);
        assertThatThrownBy(() -> scoped.require(third, build, fixture.live())).isInstanceOf(IllegalStateException.class);
        Files.writeString(fixture.epoch, "18\n");
        assertThatThrownBy(() -> scoped.require(first, build, fixture.live())).hasMessageContaining("stale or differs");
        Files.writeString(fixture.epoch, "17\n");
        var linked = Files.createSymbolicLink(root.resolve("linked"), fixture.releases);
        Files.createDirectory(fixture.releases.resolve("nested"));
        assertThatThrownBy(() -> fixture.deployment(linked.resolve("nested")))
                .isInstanceOf(IllegalArgumentException.class);
        var displacedDirectory = Files.move(fixture.releases, root.resolve("displaced-releases"));
        Files.createDirectory(fixture.releases);
        Files.copy(displacedDirectory.resolve(fileName(first)), fixture.release(first));
        assertThatThrownBy(() -> scoped.require(first, build, fixture.live())).isInstanceOf(IllegalStateException.class);
    }

    private static Scope scope(String tenant, String snapshot, String generation) {
        return new Scope(tenant, "cat", digest("b"), "cat.schema.items", snapshot, "embedding", "generated",
                digest(generation), digest("d"), "embedding-model", "incarnation", 7, "sha256:" + digest("a"), digest("e"));
    }

    private static String digest(String digit) { return digit.repeat(64); }

    // Independent expected canonical contract: every exact immutable scope field participates, in order.
    private static String fileName(Scope scope) {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova.generated-ann.measurement-scope.v1", scope.tenant(), scope.catalog(),
                scope.catalogDeploymentSha256(), scope.source(), scope.snapshot(), scope.target(),
                scope.generatedArtifact(), scope.generation(), scope.manifestSha256(), scope.logicalModel(),
                scope.modelIncarnation(), Integer.toString(scope.configurationVersion()), scope.modelDeployment(),
                scope.modelSignatureSha256())) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest()) + ".json";
    }

    private static WorkerInfo worker() {
        var actual = TestWorkerInfoBuilder.canonicalInventory();
        var inventory = actual.toBuilder().clearCapabilities().setImmutableArtifactCacheCapacityBytes(1024 * 1024);
        var read = BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef();
        var background = BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef();
        var hnsw = BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef();
        for (var descriptor : actual.getCapabilitiesList()) {
            if (descriptor.getRef().getCapabilityId().equals(read.getCapabilityId())
                    || descriptor.getRef().getCapabilityId().equals(background.getCapabilityId())) continue;
            if (descriptor.getRef().getCapabilityId().equals(hnsw.getCapabilityId())) {
                inventory.addCapabilities(descriptor.toBuilder().setRef(hnsw.toBuilder()
                        .setImplementationBuildId(BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID)));
            } else {
                inventory.addCapabilities(descriptor);
            }
        }
        var materializer = CapabilityDescriptor.newBuilder().setKind(CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                .setPlacement(ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                .addExecutionModes(ExecutionMode.EXECUTION_MODE_BATCH).setRequiredPrivilege("SELECT")
                .setLimits(CapabilityLimits.newBuilder().setMaxInputBytes(2L * 1024 * 1024 * 1024)
                        .setMaxOutputBytes(2L * 1024 * 1024 * 1024))
                .addSupportedArtifactFormats(BuiltInCapabilityCatalog.generatedValuesArtifactFormat());
        inventory.addCapabilities(materializer.clone().setRef(read.toBuilder()
                .setImplementationBuildId(BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID)));
        inventory.addCapabilities(materializer.setRef(background.toBuilder()
                .setImplementationBuildId(BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID)));
        return new WorkerInfo("worker", "localhost", 8080, 9090, 0,
                org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                0, 0, 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                inventory.build(), 8443, TestWorkerInfoBuilder.executionIdentity("worker"));
    }

    private static final class Fixture {
        private final Path releases;
        private final Path reports;
        private final Path key;
        private final Path epoch;
        private final Path packaged;
        private final Path inventory;
        private final KeyPair issuer;
        private final WorkerInfo worker = worker();

        Fixture(Path root) throws Exception {
            releases = Files.createDirectory(root.resolve("releases"));
            reports = Files.createDirectory(root.resolve("reports"));
            issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            key = Files.write(root.resolve("issuer.pub"), issuer.getPublic().getEncoded());
            epoch = Files.writeString(root.resolve("epoch"), EPOCH + "\n");
            packaged = Files.write(root.resolve("packaged"), new byte[]{1, 4, 7});
            inventory = Files.write(root.resolve("inventory"), worker.capabilityInventory().toByteArray());
        }

        List<WorkerInfo> live() { return List.of(worker); }

        Path release(Scope scope) { return releases.resolve(fileName(scope)); }

        CoordinatorGeneratedAnnModelDeployment deployment(Path release) {
            return new CoordinatorGeneratedAnnModelDeployment(key, release, epoch, packaged);
        }

        Report issue(Scope scope) throws Exception {
            long now = Instant.now().getEpochSecond();
            var report = new Report(scope, digest("a"), now - 1, now + 120, EPOCH, true);
            var mapper = org.pangrova.common.json.JsonMapperFactory.create();
            byte[] contents = mapper.writeValueAsBytes(report);
            var reportFile = Files.write(reports.resolve(fileName(scope)), contents);
            var hash = Sha256Digests.sha256Hex(Files.readAllBytes(packaged));
            var measurement = Sha256Digests.sha256Hex(contents);
            var release = new Release("1".repeat(40), "fixture-release", "linux-x86_64", "1", "1");
            var acceptance = new Acceptance(TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT, release,
                    new Artifacts(hash, hash, hash, Sha256Digests.sha256Hex(Files.readAllBytes(inventory))),
                    "test-only", measurement, Set.of("GENERATED_ANN:MEASURED_MODEL_V1:" + measurement));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(issuer.getPrivate());
            signer.update(acceptance.canonicalPayload());
            mapper.writeValue(release(scope).toFile(), Map.of("version", 1, "release", release,
                    "workerArtifact", packaged.toString(), "nativeLibrary", packaged.toString(),
                    "registeredWorkerInventory", inventory.toString(), "proofs", List.of(Map.of(
                            "acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                            "report", reportFile.toString()))));
            return report;
        }
    }
}
