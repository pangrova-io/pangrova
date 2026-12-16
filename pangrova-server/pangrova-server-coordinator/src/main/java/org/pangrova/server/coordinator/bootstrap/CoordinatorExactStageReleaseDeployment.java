package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.coordinator.file.importing.FrozenStageReadIssuer;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Loads explicitly enrolled exact FILE roles without adding a public route or selecting another Worker. */
@Internal
public final class CoordinatorExactStageReleaseDeployment {
    private static final int MAX_SETTINGS_BYTES = 32 * 1024;

    private CoordinatorExactStageReleaseDeployment() {}

    /** Local deployment owner pins the already enrolled physical Worker, as in compaction peer setup. */
    record Settings(String workerId, WorkerExecutionIdentity execution, Map<String, String> storage,
            FileCapabilityKeys keys, int maxConcurrent, long maxReadBytes) {
        Settings {
            if (workerId == null || workerId.isBlank() || !workerId.equals(workerId.strip())) {
                throw new IllegalArgumentException("Exact FILE requires an explicitly enrolled Worker");
            }
            Objects.requireNonNull(execution, "original enrolled Worker execution");
            Objects.requireNonNull(keys, "FILE key references");
            storage = Map.copyOf(storage);
            if (maxConcurrent <= 0 || maxConcurrent > 8 || maxReadBytes <= 0 || maxReadBytes == Long.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "Exact FILE requires bounded Coordinator concurrency and read bytes");
            }
        }
    }

    /** Absent paths preserve the ordinary startup. A partial release cannot select this private mode. */
    public static Optional<TrustedExactStageRelease> load(String[] args, Path runningCoordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--exact-stage-coordinator-trust-key");
        var evidence = VerifiedRoleDeployment.argument(args, "--exact-stage-coordinator-release");
        var enrolled = VerifiedRoleDeployment.argument(args, "--exact-stage-coordinator-settings");
        var retirementPath = VerifiedRoleDeployment.argument(args, "--exact-stage-retirement-release");
        if (key.isEmpty() && evidence.isEmpty() && enrolled.isEmpty() && retirementPath.isEmpty()) {
            return Optional.empty();
        }
        if (key.isEmpty() || evidence.isEmpty() || enrolled.isEmpty()) {
            throw new IllegalArgumentException("Exact FILE Coordinator requires all three explicit deployment paths");
        }
        var roles = VerifiedRoleDeployment.verifiedExactStage(key.orElseThrow(), evidence.orElseThrow(),
                runningCoordinator, Optional.empty());
        var settings = readSettings(enrolled.orElseThrow());
        var worker = new FrozenStageReadIssuer.AcceptedWorker(settings.workerId(), settings.execution());
        var read = new TrustedExactStageRelease.FrozenRead(roles.get(TrustedReleaseRole.FILE_FROZEN_STAGE_READ),
                worker, settings.maxConcurrent(), settings.maxReadBytes());
        var child = new TrustedExactStageRelease.FrozenNativeChild(
                roles.get(TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD), worker.id(), worker.execution());
        var retirement = retirementPath.isEmpty()
                ? Optional.<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole>empty()
                : Optional.of(VerifiedRoleDeployment.verifiedDisplacedStageRetirement(key.orElseThrow(),
                        retirementPath.orElseThrow(), runningCoordinator));
        return Optional.of(new TrustedExactStageRelease(roles.get(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION),
                new FileStorageConfig(settings.storage()), settings.keys(), Optional.of(read), Optional.of(child),
                retirement));
    }

    static Settings readSettings(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("Missing exact FILE Coordinator settings");
        try (var input = Files.newInputStream(file)) {
            var bytes = input.readNBytes(MAX_SETTINGS_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SETTINGS_BYTES) {
                throw new IOException("Invalid exact FILE Coordinator settings size");
            }
            // Required typed fields are checked by their constructors. Cluster key references allow a null tenant.
            return JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(bytes, Settings.class);
        }
    }
}
