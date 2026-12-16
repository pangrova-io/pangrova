package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Positive exact role mapping on the original registered Worker snapshots, using test evidence only. */
class TrustedOfficialIndexCoordinatorReleaseTest {
    private static final String VECTOR = "LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:4";
    private static final String TEXT = "LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15";

    @Test
    void independentSignedRolesRetainTheirOriginalRegisteredProcesses(@TempDir Path root) throws Exception {
        var producer = TestWorkerInfoBuilder.active("producer", "worker-a", 8080, 9090);
        var observer = TestWorkerInfoBuilder.active("observer", "worker-b", 8081, 9091);
        var reader = TestWorkerInfoBuilder.active("reader", "worker-c", 8082, 9092);
        var release = new TrustedOfficialIndexCoordinatorRelease(List.of(
                new TrustedOfficialIndexCoordinatorRelease.WorkerRole(producer,
                        signed(root, producer, TrustedReleaseRole.OFFICIAL_INDEX_BUILD, Set.of(VECTOR + ":producer"))),
                new TrustedOfficialIndexCoordinatorRelease.WorkerRole(observer,
                        signed(root, observer, TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE,
                                Set.of(VECTOR + ":observer"))),
                new TrustedOfficialIndexCoordinatorRelease.WorkerRole(reader,
                        signed(root, reader, TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ, Set.of(TEXT + ":reader")))),
                Optional.of((query, key, snapshot, intent) -> Optional.empty()));
        var enrollments = release.enrollments();
        assertThat(enrollments).extracting(enrollment -> enrollment.worker().workerId())
                .containsExactly("producer", "observer", "reader");
        assertThat(enrollments).extracting(enrollment -> enrollment.qualification().role()).containsExactly(
                LanceIndexQualificationRole.BUILD,
                LanceIndexQualificationRole.INDEPENDENT_OBSERVE,
                LanceIndexQualificationRole.SELECTED_READ);
        for (var enrollment : enrollments) {
            var qualification = enrollment.qualification();
            assertThat(enrollment.qualifies(enrollment.worker(), qualification.profiles().iterator().next(),
                    qualification.role())).isTrue();
        }
    }

    @Test
    void scalarReleaseRequiresIndependentRegisteredRolesForTheSameExactCohort(@TempDir Path root)
            throws Exception {
        var producer = TestWorkerInfoBuilder.active("scalar-build", "worker-a", 8080, 9090);
        var observer = TestWorkerInfoBuilder.active("scalar-observe", "worker-b", 8081, 9091);
        var cohort = Set.of("LANCE15:S3:STABLE_ID:BTREE:scalar-build");
        var build = new TrustedScalarIndexCoordinatorRelease.WorkerRole(producer,
                signed(root, producer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD, cohort));
        var observe = new TrustedScalarIndexCoordinatorRelease.WorkerRole(observer,
                signed(root, observer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE:scalar-observe")));
        var release = new TrustedScalarIndexCoordinatorRelease(build, observe);
        assertThat(release.producer().worker()).isSameAs(producer);
        assertThat(release.observer().worker()).isSameAs(observer);
        assertThat(release.segmentCount()).isEqualTo(1);
        var dualBuild = new TrustedScalarIndexCoordinatorRelease.WorkerRole(producer,
                signed(root, producer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE_TWO:scalar-build")));
        var dualObserve = new TrustedScalarIndexCoordinatorRelease.WorkerRole(observer,
                signed(root, observer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE_TWO:scalar-observe")));
        assertThat(new TrustedScalarIndexCoordinatorRelease(dualBuild, dualObserve).segmentCount()).isEqualTo(2);
        assertThatThrownBy(() -> new TrustedScalarIndexCoordinatorRelease(dualBuild, observe))
                .isInstanceOf(IllegalArgumentException.class);
        var sdkBuild = new TrustedScalarIndexCoordinatorRelease.WorkerRole(producer,
                signed(root, producer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE_SDK_EXACT_THREE:scalar-build")));
        var sdkObserve = new TrustedScalarIndexCoordinatorRelease.WorkerRole(observer,
                signed(root, observer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE_SDK_EXACT_THREE:scalar-observe")));
        assertThat(new TrustedScalarIndexCoordinatorRelease(sdkBuild, sdkObserve).segmentCount()).isEqualTo(3);
        assertThatThrownBy(() -> new TrustedScalarIndexCoordinatorRelease(sdkBuild, dualObserve))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(release.producer().matches(producer)).isTrue();
        assertThat(release.producer().matches(observer)).isFalse();
        assertThat(release.observer().matches(observer.withHealthState(
                org.pangrova.scheduler.api.enums.HealthState.DECOMMISSIONING))).isFalse();
        var moved = TestWorkerInfoBuilder.active("scalar-build", "worker-a", 8180, 9090);
        assertThat(release.producer().matches(moved)).isFalse();
        var sameProcess = new TrustedScalarIndexCoordinatorRelease.WorkerRole(producer,
                signed(root, producer, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE, cohort));
        assertThatThrownBy(() -> new TrustedScalarIndexCoordinatorRelease(build, sameProcess))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("two independent Workers");
        var vector = new TrustedScalarIndexCoordinatorRelease.WorkerRole(producer,
                signed(root, producer, TrustedReleaseRole.OFFICIAL_INDEX_BUILD, Set.of(VECTOR)));
        assertThatThrownBy(() -> new TrustedScalarIndexCoordinatorRelease(vector, observe))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("exact S3 B-tree");
    }

    @Test
    void scalarSelectionOnlyAcceptsItsOwnSignedRegisteredReader(@TempDir Path root) throws Exception {
        var reader = TestWorkerInfoBuilder.active("scalar-read", "worker-c", 8082, 9092);
        var source = new TrustedScalarIndexCoordinatorRelease.WorkerRole(reader,
                signed(root, reader, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE:EQUALITY:" + reader.workerId())));
        var role = new TrustedScalarIndexCoordinatorRelease.SelectedRead(source, (query, key, snapshot, predicate) ->
                Optional.empty());
        var target = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ScalarReadTarget(
                reader.workerId(), reader.workerExecutionIdentity().toProto(), reader.capabilityInventory());
        assertThat(role.matchesTarget(target, reader)).isTrue();
        var dualReader = new TrustedScalarIndexCoordinatorRelease.WorkerRole(reader,
                signed(root, reader, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO:" + reader.workerId())));
        var dual = new TrustedScalarIndexCoordinatorRelease.SelectedRead(dualReader,
                (query, key, snapshot, predicate) -> Optional.empty());
        var dualTarget = new ScalarReadTarget(reader.workerId(), reader.workerExecutionIdentity().toProto(),
                reader.capabilityInventory(), NativeScalarIndexReadProfile.EXACT_TWO);
        assertThat(dual.matchesTarget(dualTarget, reader)).isTrue();
        assertThat(dual.matchesTarget(target, reader)).isFalse();
        assertThat(role.matchesTarget(dualTarget, reader)).isFalse();
        assertThat(role.matchesTarget(target, reader.withHealthState(
                org.pangrova.scheduler.api.enums.HealthState.SUSPECT))).isFalse();
        var producer = new TrustedScalarIndexCoordinatorRelease.WorkerRole(reader,
                signed(root, reader, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                        Set.of("LANCE15:S3:STABLE_ID:BTREE")));
        assertThatThrownBy(() -> new TrustedScalarIndexCoordinatorRelease.SelectedRead(producer,
                (query, key, snapshot, predicate) -> Optional.empty())).isInstanceOf(IllegalArgumentException.class);
    }

    private static TrustedReleaseEvidence.VerifiedRole signed(Path root, WorkerInfo worker,
            TrustedReleaseRole role, Set<String> cohorts) throws Exception {
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "index-fixture",
                "linux-x86_64", "7", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        Path workerArtifact = Files.writeString(root.resolve("worker"), "fixture worker");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture native");
        Path inventory = Files.write(root.resolve(role.name() + "-inventory"), worker.capabilityInventory().toByteArray());
        Path report = Files.writeString(root.resolve(role.name()), "fixture independent " + role);
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(workerArtifact),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, "fixture-" + role,
                digest(report), cohorts);
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(acceptance.canonicalPayload());
        return TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, workerArtifact, nativeArtifact,
                        inventory, report));
    }

    private static String digest(Path path) throws Exception {
        return java.util.HexFormat.of().formatHex(Sha256Digests.sha256().digest(Files.readAllBytes(path)));
    }
}
