package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.file.importing.RetainedStageFileIssuer;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileQualification;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Objects;
import java.util.Optional;

/** No default installation: the same-version proof and exact enrolled Worker are explicit startup inputs. */
record CoordinatorRetainedStageFileDeployment(RetainedStageFileIssuer.Installed worker, int maxConcurrent) {
    private static final int MAX_CONCURRENT = 8;
    private static final int MAX_SETTINGS_BYTES = 4096;

    CoordinatorRetainedStageFileDeployment {
        Objects.requireNonNull(worker);
        if (maxConcurrent <= 0 || maxConcurrent > MAX_CONCURRENT) {
            throw new IllegalArgumentException("Invalid retained FILE Coordinator read concurrency");
        }
    }

    record Settings(String workerId, WorkerExecutionIdentity execution, int maxConcurrent) {}

    static Optional<CoordinatorRetainedStageFileDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--retained-file-coordinator-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--retained-file-coordinator-release");
        var settings = VerifiedRoleDeployment.argument(args, "--retained-file-coordinator-settings");
        if (key.isEmpty() && manifest.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Retained FILE Coordinator requires three explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedRetainedStageFile(key.orElseThrow(), manifest.orElseThrow(),
                coordinator, Optional.empty());
        var qualification = new RetainedStageFileQualification(
                verified.retainedStageFileBackendSha256(), verified.acceptance().acceptanceSha256(),
                verified.observedArtifacts().inventorySha256());
        try (var input = Files.newInputStream(settings.orElseThrow())) {
            var bytes = input.readNBytes(MAX_SETTINGS_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SETTINGS_BYTES) {
                throw new IOException("Retained FILE deployment settings exceed their bound");
            }
            var loaded = JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(bytes, Settings.class);
            var installed = new RetainedStageFileIssuer.Installed(loaded.workerId(), loaded.execution(), qualification);
            return Optional.of(new CoordinatorRetainedStageFileDeployment(installed, loaded.maxConcurrent()));
        }
    }
}
