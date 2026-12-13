package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.client.http.DatasetClient;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.transport.client.ResultSchemaIdentity;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-only signer over a completed private replay. No deployment key or production release is created. */
final class PhysicalVectorAcceptance {
    private PhysicalVectorAcceptance() {}

    static List<String> arguments(Path root, LocalRuntimeArtifacts artifacts, String source, String cohort,
            String manifest, String plan, List<Long> verified, byte[] inventory) throws Exception {
        var mapper = JsonMapperFactory.shared();
        var role = TrustedReleaseRole.DATASET_PHYSICAL_VECTOR;
        var report = Files.write(root.resolve("private-replay.json"), mapper.writeValueAsBytes(Map.of(
                "manifest", manifest, "plan", plan, "rows", verified, "cohort", cohort,
                "roles", artifacts.manifestSha256())));
        return signedArguments(root, artifacts, source, cohort, Map.of(role, report), inventory);
    }

    static List<String> signedArguments(Path root, LocalRuntimeArtifacts artifacts, String source, String cohort,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        var mapper = JsonMapperFactory.shared();
        var keypair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var key = Files.write(root.resolve("fixture.der"), keypair.getPublic().getEncoded());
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
            var accepted = new TrustedReleaseEvidence.Acceptance(item.getKey(), release, hashes, "private-replay",
                    LocalRuntimeArtifacts.hash(report), Set.of(cohort));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keypair.getPrivate());
            signer.update(accepted.canonicalPayload());
            proofs.add(Map.of("acceptance", accepted, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                    "report", report.toString()));
            org.slf4j.LoggerFactory.getLogger(PhysicalVectorAcceptance.class)
                    .info("Private Dataset role={} cohort={} report={} inventory={}", item.getKey(), cohort,
                            accepted.acceptanceSha256(), hashes.inventorySha256());
        }
        var deployment = Files.write(root.resolve("dataset-release.json"), mapper.writeValueAsBytes(Map.of(
                "version", 1, "release", release, "workerArtifact", worker.toString(),
                "nativeLibrary", nativeLibrary.toString(), "registeredWorkerInventory", observed.toString(),
                "proofs", proofs)));
        return List.of("--dataset-trust-key", key.toString(), "--dataset-release", deployment.toString());
    }

    static void verify(IndependentLocalProcesses processes, String manifest, String plan,
            List<String> starts, List<Long> expected) throws Exception {
        var id = new DatasetVersionId("spec_catalog", "default", "mixed_physical_dataset", 1);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var datasets = client.trainingDatasets();
            var status = datasets.versionStatus(id);
            assertThat(status.manifestSha256()).isEqualTo(manifest);
            assertThat(status.physicalRead()).isNotNull();
            assertThat(status.physicalRead().planSha256()).isEqualTo(plan);
            var pages = datasets.iteratePhysicalMembers(status, null, 1, Duration.ofMinutes(2));
            var actual = new ArrayList<Long>();
            var tokens = new ArrayList<String>();
            while (pages.hasNext()) {
                var page = pages.next();
                assertThat(page.members()).hasSize(1);
                var member = page.members().get(0);
                tokens.add(member.token());
                assertThat(tokens.size()).isLessThanOrEqualTo(starts.size());
                for (int attempts = 0; !member.exhausted(); attempts++) {
                    assertThat(attempts).isLessThan(16);
                    var draft = new Draft();
                    var result = datasets.readPhysicalPage(status, member, List.of("id"), 1, draft,
                            Duration.ofMinutes(1));
                    assertThat(result.rowCount()).isEqualTo(draft.rows.size());
                    if (actual.isEmpty() && !draft.rows.isEmpty()) {
                        // Discard uncommitted work and replay the exact same application checkpoint.
                        var replay = new Draft();
                        assertThat(datasets.readPhysicalPage(status, member, List.of("id"), 1, replay,
                                Duration.ofMinutes(1))).isEqualTo(result);
                        assertThat(replay.rows).isEqualTo(draft.rows);
                    }
                    actual.addAll(draft.rows);
                    member = result.checkpoint();
                }
            }
            assertThat(tokens).isEqualTo(starts);
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            org.slf4j.LoggerFactory.getLogger(PhysicalVectorAcceptance.class)
                    .info("Public Dataset plan={} members={} rows={}", plan, tokens.size(), actual);
        }
    }

    private static final class Draft implements DatasetClient.PhysicalPageDraft {
        private final List<Long> rows = new ArrayList<>();

        @Override public void schema(List<ColumnDescriptor> projection, ResultSchemaIdentity identity) {
            assertThat(projection).extracting(ColumnDescriptor::name).containsExactly("id");
            assertThat(identity).isNotNull();
        }

        @Override public void append(Object[] projectedRow) {
            assertThat(projectedRow).hasSize(1);
            rows.add((Long) projectedRow[0]);
        }
    }
}
