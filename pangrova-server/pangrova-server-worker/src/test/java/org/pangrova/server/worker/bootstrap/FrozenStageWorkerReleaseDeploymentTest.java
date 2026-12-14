package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class FrozenStageWorkerReleaseDeploymentTest {
    @TempDir
    Path root;

    @Test
    void ordinaryWorkerDoesNotLoadOrEnrollFrozenFileRead() throws Exception {
        assertThat(FrozenStageWorkerReleaseDeployment.load(new String[] {"--config", "worker.yml"}, null, null))
                .isEmpty();
    }

    @Test
    void aPartialRoleDeclarationFailsBeforeReadingFilesOrConstructingStorage() {
        var args = new String[] {"--exact-stage-worker-settings", root.resolve("missing-worker.json").toString()};
        assertThatIllegalArgumentException().isThrownBy(
                () -> FrozenStageWorkerReleaseDeployment.load(args, null, null))
                .withMessageContaining("all four explicit deployment paths");
    }

    @Test
    void duplicateProofSelectorCannotSelectAnotherRole() {
        String key = root.resolve("trust-key").toString();
        var args = new String[] {"--exact-stage-worker-trust-key", key, "--exact-stage-worker-trust-key", key};
        assertThatIllegalArgumentException().isThrownBy(
                () -> FrozenStageWorkerReleaseDeployment.load(args, null, null))
                .withMessageContaining("Missing or repeated role deployment option");
    }
    @Test
    void deploymentRequiresAnHttpsOriginWithoutAnEmbeddedRoute() {
        assertThatIllegalArgumentException().isThrownBy(() -> new FrozenStageWorkerReleaseDeployment.Deployment(
                "http://coordinator.invalid", root, root, root, null, 1))
                .withMessageContaining("private HTTPS control origin");
        assertThatIllegalArgumentException().isThrownBy(() -> new FrozenStageWorkerReleaseDeployment.Deployment(
                "https://coordinator.invalid/v1", root, root, root, null, 1))
                .withMessageContaining("private HTTPS control origin");
    }

    @Test
    void deploymentReadsClusterScopedKeyReferencesWithoutAddingATenant() throws Exception {
        String id = "9f155231-2c18-4371-a888-2b1b89195801";
        var settings = Files.writeString(root.resolve("worker.json"), """
                {"controlOrigin":"https://coordinator.invalid",
                 "coordinatorCertificate":"/coordinator.pem","rootCa":"/root.pem","peerCredentialFile":"/peer",
                 "keys":{"activeGeneration":"%s",
                         "generations":{"%s":{"prefix":"ENV","key":"STAGE_KEY","tenantId":null}}},
                 "maxConcurrent":1}
                """.formatted(id, id));
        var parsed = FrozenStageWorkerReleaseDeployment.readSettings(settings);
        assertThat(parsed.keys().activeGeneration().toString()).isEqualTo(id);
        assertThat(parsed.maxConcurrent()).isEqualTo(1);
    }

    @Test
    void deploymentRejectsUnboundedConcurrency() {
        assertThatIllegalArgumentException().isThrownBy(() -> new FrozenStageWorkerReleaseDeployment.Deployment(
                "https://coordinator.invalid", root, root, root, null, Integer.MAX_VALUE))
                .withMessageContaining("bounded Worker concurrency");
    }
}
