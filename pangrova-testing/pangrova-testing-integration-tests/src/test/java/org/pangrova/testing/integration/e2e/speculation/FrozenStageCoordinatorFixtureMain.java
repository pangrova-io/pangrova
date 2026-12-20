package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.enums.StageSourceSelectionMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.coordinator.bootstrap.CoordinatorExactStageReleaseDeployment;
import org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain;
import org.pangrova.server.coordinator.bootstrap.TrustedCoordinatorRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedDatasetRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedExternalLanceRegistration;
import org.pangrova.server.coordinator.bootstrap.TrustedExternalTableMetadataRelease;
import org.pangrova.server.coordinator.bootstrap.TrustedRealtimeEventRelease;
import org.pangrova.server.coordinator.embedding.EmbeddedCoordinator;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Isolated packaged-process fixture. Uses the production typed owner, not a new HTTP endpoint. */
public final class FrozenStageCoordinatorFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.frozen-stage-qualification";
    static final String REPLAY_DIFFERENT_VERSION = "replay-different-version.json";
    static final String RETAINED_INSERT = "retained-insert.json";
    static final String RETAINED_SUBMITTED = "retained-submitted";
    private static final Duration INPUT_TIMEOUT = Duration.ofMinutes(3);

    record Deployment(String workerId, WorkerExecutionIdentity execution, Map<String, String> storage,
            FileCapabilityKeys keys, int maxConcurrent, long maxReadBytes) {}

    record RetainedInsert(String queryId, long version, String membershipId, String locator, String mimeType,
            long size, String checksum) {
        @Override public String toString() { return "RetainedInsert[identity=REDACTED]"; }
    }

    private FrozenStageCoordinatorFixtureMain() {}

    public static void main(String[] args) throws Exception {
        var config = ServerConfigurationLoader.load(args, "coordinator.yml");
        Path root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        var mapper = JsonMapperFactory.shared();
        var stage = CoordinatorExactStageReleaseDeployment.load(new String[] {
                "--exact-stage-coordinator-trust-key", root.resolve("trust-key").toString(),
                "--exact-stage-coordinator-release", root.resolve("coordinator-release.json").toString(),
                "--exact-stage-retirement-release", root.resolve("retirement-release.json").toString(),
                "--exact-stage-coordinator-settings", root.resolve("deployment.json").toString()},
                VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class)).orElseThrow();
        var release = new TrustedCoordinatorRelease(Optional.empty(), TrustedDatasetRelease.unavailable(),
                Optional.empty(), TrustedRealtimeEventRelease.unavailable(), Optional.empty(),
                TrustedExternalLanceRegistration.unavailable(), TrustedExternalTableMetadataRelease.unavailable(),
                Optional.of(stage));
        try (var coordinator = EmbeddedCoordinator.startQualifiedRelease(config, Optional.empty(), Optional.empty(),
                release, args)) {
            var hook = new Thread(coordinator::close, "exact-stage-fixture-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                Path request = root.resolve("request.json");
                awaitOriginalRequest(request);
                StageImportRequest originalRequest = mapper.readValue(request.toFile(), StageImportRequest.class);
                try (var authentication = new AuthenticationRequest(ProcessSecurityAuthority.USER,
                        ProcessSecurityAuthority.PASSWORD.toCharArray(), null, null, Map.of(), "127.0.0.1")) {
                    coordinator.submitExactStagePreparation(stage, authentication, originalRequest);
                }
                Path conflictingReplay = root.resolve(REPLAY_DIFFERENT_VERSION);
                if (Files.isRegularFile(conflictingReplay)) {
                    var changed = mapper.readValue(conflictingReplay.toFile(), StageImportRequest.class);
                    requireVersionOnlyReplacement(originalRequest, changed);
                    assertOriginalSelection(coordinator, stage, changed);
                }
                Files.createFile(root.resolve("submitted-" + ProcessHandle.current().pid()));
                if (Files.isRegularFile(conflictingReplay)) submitRetainedFile(coordinator, root);
                new CountDownLatch(1).await();
            } finally {
                Runtime.getRuntime().removeShutdownHook(hook);
            }
        }
    }

    private static void submitRetainedFile(EmbeddedCoordinator coordinator, Path root) throws Exception {
        var request = root.resolve(RETAINED_INSERT);
        awaitOriginalRequest(request);
        var source = JsonMapperFactory.shared().readValue(request.toFile(), RetainedInsert.class);
        Files.delete(request);
        var reference = org.pangrova.filesystem.api.blob.ExactManagedFileReference.parse(
                source.locator(), source.mimeType(), source.size(), source.checksum());
        String sql = "INSERT INTO lance_frozen_stage.default.records SELECT CAST(202 AS BIGINT), "
                + "ROW(data => CAST(NULL AS VARBINARY), uri => CAST(NULL AS VARCHAR))";
        var target = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "lance_frozen_stage", "default", "records");
        var from = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                "lance_frozen_stage", "default", "imported");
        var limits = new org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits(1, 1 << 20, 4 << 20, 4);
        var authentication = new AuthenticationRequest(ProcessSecurityAuthority.USER,
                ProcessSecurityAuthority.PASSWORD.toCharArray(), null, null, Map.of(), "127.0.0.1");
        var submission = coordinator.submitRetainedStageFileInsert(source.queryId(), sql, authentication, target,
                limits, from, source.version(), source.membershipId(), "attachment", reference, "payload")
                .toCompletableFuture().get(INPUT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (!submission.queryId().equals(source.queryId())) {
            throw new IllegalStateException("Retained FILE was submitted under another execution");
        }
        Files.createFile(root.resolve(RETAINED_SUBMITTED));
    }

    private static void awaitOriginalRequest(Path request) throws Exception {
        try (var watch = request.getFileSystem().newWatchService()) {
            request.getParent().register(watch, StandardWatchEventKinds.ENTRY_CREATE);
            long deadline = System.nanoTime() + INPUT_TIMEOUT.toNanos();
            while (!Files.isRegularFile(request)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new IllegalStateException("Original Stage request was not submitted to the fixture");
                }
                var key = watch.poll(remaining, TimeUnit.NANOSECONDS);
                if (key != null) {
                    key.pollEvents();
                    if (!key.reset()) {
                        throw new IllegalStateException("Original Stage request directory is no longer available");
                    }
                }
            }
        }
    }

    private static void requireVersionOnlyReplacement(StageImportRequest original, StageImportRequest changed) {
        if (!changed.importId().equals(original.importId()) || !changed.stageId().equals(original.stageId())
                || !changed.destinationTableId().equals(original.destinationTableId())
                || original.selection().mode() != StageSourceSelectionMode.EXPECTED_EXACT
                || changed.selection().mode() != original.selection().mode()
                || original.selection().sources().size() != 1 || changed.selection().sources().size() != 1) {
            throw new IllegalArgumentException("Replay fixture must preserve the original import and exact mode");
        }
        var before = original.selection().sources().get(0);
        var after = changed.selection().sources().get(0);
        if (!before.relativePath().equals(after.relativePath()) || !before.sizeBytes().equals(after.sizeBytes())
                || before.immutableVersionId().equals(after.immutableVersionId())) {
            throw new IllegalArgumentException("Replay fixture must differ only in its immutable version");
        }
    }

    private static void assertOriginalSelection(
            EmbeddedCoordinator coordinator, TrustedExactStageRelease stage,
            StageImportRequest conflictingReplay) throws Exception {
        try (var authentication = new AuthenticationRequest(ProcessSecurityAuthority.USER,
                ProcessSecurityAuthority.PASSWORD.toCharArray(), null, null, Map.of(), "127.0.0.1")) {
            coordinator.submitExactStagePreparation(stage, authentication, conflictingReplay);
        } catch (AccessDeniedException rejected) {
            if ("Stage idempotency intent differs".equals(rejected.getMessage())) {
                return;
            }
            throw rejected;
        }
        throw new IllegalStateException("Restarted Coordinator accepted another version under the original import ID");
    }
}
