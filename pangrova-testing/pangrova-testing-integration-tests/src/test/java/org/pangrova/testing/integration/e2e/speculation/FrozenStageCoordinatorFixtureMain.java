package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.coordinator.bootstrap.CoordinatorExactStageReleaseDeployment;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import org.pangrova.server.coordinator.bootstrap.TrustedCoordinatorRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedDatasetRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedExternalLanceRegistration;
import org.pangrova.server.coordinator.bootstrap.TrustedExternalTableMetadataRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedRealtimeEventRelease;
import org.pangrova.server.coordinator.embedding.EmbeddedCoordinator;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;

/** Isolated packaged-process fixture. Uses the production typed owner, not a new HTTP endpoint. */
public final class FrozenStageCoordinatorFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.frozen-stage-qualification";
    private static final Duration INPUT_TIMEOUT = Duration.ofMinutes(3);

    record Deployment(String workerId, WorkerExecutionIdentity execution, Map<String, String> storage,
            FileCapabilityKeys keys, int maxConcurrent, long maxReadBytes) {}

    private FrozenStageCoordinatorFixtureMain() {}

    public static void main(String[] args) throws Exception {
        var config = ServerConfigurationLoader.load(args, "coordinator.yml");
        Path root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        var mapper = JsonMapperFactory.shared();
        var stage = CoordinatorExactStageReleaseDeployment.load(new String[] {
                "--exact-stage-coordinator-trust-key", root.resolve("trust-key").toString(),
                "--exact-stage-coordinator-release", root.resolve("coordinator-release.json").toString(),
                "--exact-stage-coordinator-settings", root.resolve("deployment.json").toString()},
                VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class)).orElseThrow();
        var release = new TrustedCoordinatorRelease(Optional.empty(), TrustedDatasetRelease.unavailable(),
                Optional.empty(), TrustedRealtimeEventRelease.unavailable(), Optional.empty(),
                TrustedExternalLanceRegistration.unavailable(), TrustedExternalTableMetadataRelease.unavailable(),
                Optional.of(stage));
        try (var coordinator = EmbeddedCoordinator.startQualifiedRelease(config, Optional.empty(), Optional.empty(),
                release)) {
            var hook = new Thread(coordinator::close, "exact-stage-fixture-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                Path request = root.resolve("request.json");
                long started = System.nanoTime();
                while (!Files.isRegularFile(request)) {
                    if (System.nanoTime() - started >= INPUT_TIMEOUT.toNanos()) {
                        throw new IllegalStateException("Original Stage request was not submitted to the fixture");
                    }
                    Thread.sleep(50);
                }
                StageImportRequest originalRequest = mapper.readValue(request.toFile(), StageImportRequest.class);
                try (var authentication = new AuthenticationRequest(ProcessSecurityAuthority.USER,
                        ProcessSecurityAuthority.PASSWORD.toCharArray(), null, null, Map.of(), "127.0.0.1")) {
                    coordinator.submitExactStagePreparation(stage, authentication, originalRequest);
                }
                Files.createFile(root.resolve("submitted-" + ProcessHandle.current().pid()));
                new CountDownLatch(1).await();
            } finally {
                Runtime.getRuntime().removeShutdownHook(hook);
            }
        }
    }
}
