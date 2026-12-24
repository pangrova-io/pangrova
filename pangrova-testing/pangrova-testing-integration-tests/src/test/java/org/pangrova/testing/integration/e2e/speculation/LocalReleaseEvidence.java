package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease.ArtifactIdentity;
import org.pangrova.server.coordinator.bootstrap.LanceIndexedCompactionFixtureManifest.Cohort;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.ExternalMetadataReleaseCohort;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Test-only signer over completed private checks. No deployment key or production release is created. */
enum LocalReleaseEvidence {
    DATASET("dataset"),
    BLOB_EXTENT("lance-blob-extent"),
    OSS_STABLE_MUTATION("lance-oss-stable-mutation"),
    NATIVE_INDEX_OUTPUT("native-index-output"),
    NATIVE_INDEX_READ("native-index-read"),
    GENERATED_INPUT_WITNESS("generated-input-witness"),
    GENERATED_VALUES_OUTPUT("generated-values-output"),
    ICEBERG_OSS_GENERATED_SOURCE("iceberg-oss-generated-source"),
    GENERATED_VALUES_READ("generated-values-read"),
    GENERATED_INPUT_WITNESS_REMOTE("generated-input-witness-remote"),
    NATIVE_INDEX_RETIREMENT("native-index-retirement"),
    PAIMON_WRITE("paimon-write"),
    ICEBERG_WRITE("iceberg-write"),
    EXTERNAL_METADATA("external-metadata"),
    EXTERNAL_LANCE("external-lance"),
    REALTIME("realtime"),
    ORIGINAL_RESULT("original-result");

    private static final int MAX_EXTERNAL_INVENTORY_BYTES = 4 * 1024 * 1024;
    private final String domain;

    LocalReleaseEvidence(String domain) {
        this.domain = domain;
    }

    /** Install registration evidence only; this does not qualify a planning or Native role. */
    static List<String> signedExternalIcebergRegistration(PreparedSigner signer, LocalRuntimeArtifacts artifacts,
            String source, byte[] inventory, byte[] canonicalInventory, Path measuredReport,
            ArtifactIdentity artifact, int observationBytes) throws Exception {
        if (observationBytes < 2 || observationBytes > 2 * ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES
                || canonicalInventory.length == 0
                || canonicalInventory.length > MAX_EXTERNAL_INVENTORY_BYTES) {
            throw new IllegalArgumentException("Invalid bounded external Iceberg fixture evidence");
        }
        Path root = signer.key().getParent();
        Path protectedRoot = Files.createDirectory(root.resolve("protected-inventory"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))).toRealPath();
        String inventorySha = Sha256Digests.sha256Hex(canonicalInventory);
        Files.write(protectedRoot.resolve(inventorySha + ".json"), canonicalInventory,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        var cohort = ExternalMetadataReleaseCohort.ICEBERG_OSS;
        Path report = Files.writeString(root.resolve("iceberg-oss-registration-report"), """
                pangrova-external-iceberg-read-closure-acceptance-v1
                cohort=%s
                plugin_artifact_sha256=%s
                plugin_closure_sha256=%s
                qualification_evidence_sha256=%s
                immutable_inventory_sha256=%s
                """.formatted(cohort.name(), artifact.serviceArtifactSha256(), artifact.loaderClosureSha256(),
                LocalRuntimeArtifacts.hash(measuredReport), inventorySha));
        Path budget = Files.writeString(root.resolve("observation-budget"), Integer.toString(observationBytes));
        var arguments = new ArrayList<>(EXTERNAL_METADATA.signedArguments(signer, artifacts, source,
                role -> cohort.name(),
                Map.of(cohort.role(), report), inventory));
        arguments.addAll(List.of("--external-metadata-observation-budget", budget.toString(),
                "--external-iceberg-inventory-directory", protectedRoot.toString()));
        return List.copyOf(arguments);
    }

    /** Issue the isolated Stage test's independent release bundles using one signer and the same observed package. */
    static void writeFrozenStageBundles(Path root, LocalRuntimeArtifacts artifacts, String source,
            byte[] inventory, Path preparedReport, Path readReport, Path childReport, Path retainedReport,
            String backend, String target)
            throws Exception {
        var mapper = JsonMapperFactory.shared();
        var signer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Files.write(root.resolve("trust-key"), signer.getPublic().getEncoded());
        var observed = Files.write(root.resolve("worker-inventory.pb"), inventory);
        var worker = artifacts.roleArtifact("worker");
        var nativeLibrary = Path.of(System.getProperty("pangrova.e2e.local.native-lib")).toRealPath();
        var hashes = new TrustedReleaseEvidence.Artifacts(LocalRuntimeArtifacts.hash(
                artifacts.roleArtifact("coordinator")), LocalRuntimeArtifacts.hash(worker), artifacts.nativeSha256(),
                Sha256Digests.sha256Hex(inventory));
        var release = new TrustedReleaseEvidence.Release(source, "local-stage-only",
                LocalRuntimeArtifacts.classifier(), Long.toString(ProcessHandle.current().pid()), "1");
        var prepare = stageProof(signer, new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION, release, hashes, "exact-stage-preparation-fixture",
                LocalRuntimeArtifacts.hash(preparedReport), Set.of(backend)), preparedReport);
        var read = stageProof(signer, new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_FROZEN_STAGE_READ, release, hashes, "exact-stage-read-fixture",
                LocalRuntimeArtifacts.hash(readReport), Set.of("FILE:FROZEN_READ_V1:" + backend)), readReport);
        var child = stageProof(signer, new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD, release, hashes, "exact-stage-native-child-fixture",
                LocalRuntimeArtifacts.hash(childReport), Set.of("FILE:FROZEN_NATIVE_CHILD_V1:" + target)), childReport);
        var retained = stageProof(signer, new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_RETAINED_STAGE_QUERY_READ, release, hashes, "retained-stage-query-fixture",
                LocalRuntimeArtifacts.hash(retainedReport), Set.of("FILE:RETAINED_STAGE_QUERY_READ_V1:" + backend)),
                retainedReport);
        var retirementReport = root.resolve("displaced-retirement-candidate.json");
        var retirement = stageProof(signer, new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.FILE_STAGE_DISPLACED_RETIREMENT, release, hashes, "stage-retirement-fixture",
                LocalRuntimeArtifacts.hash(retirementReport), Set.of("FILE:DISPLACED_RETIREMENT_V1:" + backend)),
                retirementReport);
        for (var bundle : Map.of("worker-release.json", List.of(prepare, read),
                "retirement-release.json", List.of(retirement),
                "retained-release.json", List.of(retained),
                "coordinator-release.json", List.of(prepare, read, child)).entrySet()) {
            mapper.writeValue(root.resolve(bundle.getKey()).toFile(), Map.of("version", 1, "release", release,
                    "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                    "registeredWorkerInventory", observed.toString(), "proofs", bundle.getValue()));
        }
    }

    /** One test-only release: combined Coordinator evidence and one distinct signed artifact proof per Worker. */
    static void writeLanceCompactionBundles(Path root, LocalRuntimeArtifacts artifacts, String source,
            byte[] inventory, Map<TrustedReleaseRole, Path> reports, Cohort fixture) throws Exception {
        var planner = TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER;
        var producer = TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER;
        var observer = TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER;
        if (!reports.keySet().equals(Set.of(planner, producer, observer))) {
            throw new IllegalArgumentException("The Lance test fixture needs all three separate observed roles");
        }
        var signer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Files.write(root.resolve("trust-key"), signer.getPublic().getEncoded());
        var observed = Files.write(root.resolve("worker-inventory.pb"), inventory);
        var worker = artifacts.roleArtifact("worker");
        var nativeLibrary = Path.of(System.getProperty("pangrova.e2e.local.native-lib")).toRealPath();
        var hashes = new TrustedReleaseEvidence.Artifacts(LocalRuntimeArtifacts.hash(
                artifacts.roleArtifact("coordinator")), LocalRuntimeArtifacts.hash(worker), artifacts.nativeSha256(),
                Sha256Digests.sha256Hex(inventory));
        var release = new TrustedReleaseEvidence.Release(source, "local-lance-compaction-only",
                LocalRuntimeArtifacts.classifier(), Long.toString(ProcessHandle.current().pid()), "1");
        var proofByRole = new java.util.EnumMap<TrustedReleaseRole, Map<String, Object>>(TrustedReleaseRole.class);
        var observedReports = new java.util.HashSet<Path>();
        for (var role : List.of(planner, producer, observer)) {
            Path report = reports.get(role).toRealPath();
            if (!observedReports.add(report)) {
                throw new IllegalArgumentException("The Lance test fixture must not share a role report");
            }
            var cohort = role == planner ? fixture.planning() : fixture.finalization();
            proofByRole.put(role, stageProof(signer, new TrustedReleaseEvidence.Acceptance(role, release, hashes,
                    "lance-compaction-fixture-" + role.name(), LocalRuntimeArtifacts.hash(report),
                    Set.of(cohort)), report));
        }
        var mapper = JsonMapperFactory.shared();
        for (var bundle : Map.of("lance-coordinator-release.json", List.of(
                        proofByRole.get(planner), proofByRole.get(producer), proofByRole.get(observer)),
                "lance-planner-release.json", List.of(proofByRole.get(planner)),
                "lance-producer-release.json", List.of(proofByRole.get(producer)),
                "lance-observer-release.json", List.of(proofByRole.get(observer))).entrySet()) {
            mapper.writeValue(root.resolve(bundle.getKey()).toFile(), Map.of("version", 1, "release", release,
                    "workerArtifact", worker.toString(), "nativeLibrary", nativeLibrary.toString(),
                    "registeredWorkerInventory", observed.toString(), "proofs", bundle.getValue()));
        }
    }

    private static Map<String, Object> stageProof(java.security.KeyPair keypair,
            TrustedReleaseEvidence.Acceptance acceptance, Path report) throws Exception {
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keypair.getPrivate());
        signature.update(acceptance.canonicalPayload());
        return Map.of("acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signature.sign()),
                "report", report.toRealPath().toString());
    }

    List<String> signedArguments(Path root, LocalRuntimeArtifacts artifacts, String source, String cohort,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        return signedArguments(root, artifacts, source, role -> cohort, reports, inventory);
    }

    List<String> signedArguments(Path root, LocalRuntimeArtifacts artifacts, String source,
            java.util.function.Function<TrustedReleaseRole, String> cohorts,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        return signedArguments(prepare(root), artifacts, source, cohorts, reports, inventory);
    }

    PreparedSigner prepare(Path root) throws Exception {
        var keypair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Path key = Files.write(root.resolve("fixture.der"), keypair.getPublic().getEncoded());
        return new PreparedSigner(keypair, key, root.resolve(domain + "-release.json"));
    }

    record PreparedSigner(java.security.KeyPair keypair, Path key, Path deployment) {}

    List<String> arguments(PreparedSigner prepared) {
        return List.of("--" + domain + "-trust-key", prepared.key().toString(),
                "--" + domain + "-release", prepared.deployment().toString());
    }

    List<String> signedArguments(PreparedSigner prepared, LocalRuntimeArtifacts artifacts, String source,
            java.util.function.Function<TrustedReleaseRole, String> cohorts,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        return signedCohorts(prepared, artifacts, source, role -> Set.of(cohorts.apply(role)), reports, inventory);
    }

    List<String> signedCohorts(PreparedSigner prepared, LocalRuntimeArtifacts artifacts, String source,
            java.util.function.Function<TrustedReleaseRole, Set<String>> cohorts,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        var mapper = JsonMapperFactory.shared();
        Path root = prepared.key().getParent();
        var observed = Files.write(root.resolve("worker-inventory.pb"), inventory);
        var worker = artifacts.roleArtifact("worker");
        var nativeLibrary = Path.of(System.getProperty("pangrova.e2e.local.native-lib")).toRealPath();
        var hashes = new TrustedReleaseEvidence.Artifacts(LocalRuntimeArtifacts.hash(artifacts.roleArtifact(
                "coordinator")), LocalRuntimeArtifacts.hash(worker), artifacts.nativeSha256(),
                Sha256Digests.sha256Hex(inventory));
        var release = new TrustedReleaseEvidence.Release(source, "local-test-only",
                LocalRuntimeArtifacts.classifier(), Long.toString(ProcessHandle.current().pid()), "1");
        var proofs = new ArrayList<Map<String, Object>>();
        for (var item : reports.entrySet()) {
            var report = item.getValue();
            var cohort = Set.copyOf(cohorts.apply(item.getKey()));
            var accepted = new TrustedReleaseEvidence.Acceptance(item.getKey(), release, hashes, "private-replay",
                    LocalRuntimeArtifacts.hash(report), cohort);
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(prepared.keypair().getPrivate());
            signer.update(accepted.canonicalPayload());
            proofs.add(Map.of("acceptance", accepted, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                    "report", report.toString()));
            org.slf4j.LoggerFactory.getLogger(LocalReleaseEvidence.class)
                    .info("Private replay role={} cohort={} report={} inventory={}", item.getKey(), cohort,
                            accepted.acceptanceSha256(), hashes.inventorySha256());
        }
        Path staging = Files.createTempFile(root, domain + "-release-", ".json");
        try {
            Files.write(staging, mapper.writeValueAsBytes(Map.of(
                    "version", 1, "release", release, "workerArtifact", worker.toString(),
                    "nativeLibrary", nativeLibrary.toString(), "registeredWorkerInventory", observed.toString(),
                    "proofs", proofs)));
            Files.move(staging, prepared.deployment(), java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(staging);
        }
        return arguments(prepared);
    }
}
