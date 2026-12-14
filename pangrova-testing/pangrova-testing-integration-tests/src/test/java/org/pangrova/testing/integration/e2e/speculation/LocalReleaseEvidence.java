package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import java.nio.file.Files;
import java.nio.file.Path;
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
    REALTIME("realtime");

    private final String domain;

    LocalReleaseEvidence(String domain) {
        this.domain = domain;
    }

    List<String> signedArguments(Path root, LocalRuntimeArtifacts artifacts, String source, String cohort,
            Map<TrustedReleaseRole, Path> reports, byte[] inventory) throws Exception {
        return signedArguments(root, artifacts, source, role -> cohort, reports, inventory);
    }

    List<String> signedArguments(Path root, LocalRuntimeArtifacts artifacts, String source,
            java.util.function.Function<TrustedReleaseRole, String> cohorts,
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
            String cohort = cohorts.apply(item.getKey());
            var accepted = new TrustedReleaseEvidence.Acceptance(item.getKey(), release, hashes, "private-replay",
                    LocalRuntimeArtifacts.hash(report), Set.of(cohort));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keypair.getPrivate());
            signer.update(accepted.canonicalPayload());
            proofs.add(Map.of("acceptance", accepted, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                    "report", report.toString()));
            org.slf4j.LoggerFactory.getLogger(LocalReleaseEvidence.class)
                    .info("Private replay role={} cohort={} report={} inventory={}", item.getKey(), cohort,
                            accepted.acceptanceSha256(), hashes.inventorySha256());
        }
        var deployment = Files.write(root.resolve(domain + "-release.json"), mapper.writeValueAsBytes(Map.of(
                "version", 1, "release", release, "workerArtifact", worker.toString(),
                "nativeLibrary", nativeLibrary.toString(), "registeredWorkerInventory", observed.toString(),
                "proofs", proofs)));
        return List.of("--" + domain + "-trust-key", key.toString(),
                "--" + domain + "-release", deployment.toString());
    }
}
