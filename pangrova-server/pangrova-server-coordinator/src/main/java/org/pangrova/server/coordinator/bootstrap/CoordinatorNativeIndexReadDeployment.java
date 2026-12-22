package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts.NativeIndexPlacement;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Routes only exact immutable index reads to the separately qualified original registered Worker. */
record CoordinatorNativeIndexReadDeployment(VerifiedRole proof, NativeIndexOutputConfiguration geometry,
        String workerId, WorkerExecutionIdentity executionIdentity, String credentialRef)
        implements NativeIndexPlacement {
    record Settings(NativeIndexDeploymentInputs.Settings read, String workerId,
            WorkerExecutionIdentity executionIdentity) {}

    CoordinatorNativeIndexReadDeployment {
        Objects.requireNonNull(executionIdentity);
        proof.requireNativeIndexRead(
                NativeIndexDeploymentInputs.readConfigurationSha256(workerId, geometry, credentialRef));
    }

    static Optional<CoordinatorNativeIndexReadDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-read-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--native-index-read-release");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-read-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Native index read placement requires three explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedNativeIndexReadAtCoordinator(
                key.orElseThrow(), release.orElseThrow(), coordinator);
        var input = NativeIndexDeploymentInputs.readTypedSettings(settings.orElseThrow(), Settings.class);
        return Optional.of(new CoordinatorNativeIndexReadDeployment(verified, input.read().geometry(),
                input.workerId(), input.executionIdentity(), input.read().credentialRef()));
    }

    @Override
    public boolean supports(String tenant, List<OperatorBinding> bindings, WorkerInfo worker) {
        if (!geometry.tenant().equals(tenant) || !workerId.equals(worker.workerId()) || worker.copyTaskTlsPort() <= 0
                || !executionIdentity.equals(worker.workerExecutionIdentity())
                || !Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(),
                        proof.observedArtifacts().inventorySha256())) {
            return false;
        }
        return qualifiedOperators(bindings);
    }

    @Override
    public long admittedReadBytes(String tenant, OperatorBinding operator) {
        if (!geometry.tenant().equals(tenant) || operator.hasModel() || operator.hasOutputArtifact()
                || operator.getArtifactsCount() != 1) return 0;
        var artifact = operator.getArtifacts(0);
        if (!artifact.hasOriginalIndexStorage()
                || !(org.pangrova.generation.api.constants.GenerationOutputTypeIds.TEXT_INDEX
                        .equals(artifact.getArtifactType())
                || org.pangrova.generation.api.constants.GenerationOutputTypeIds.VECTOR_INDEX
                        .equals(artifact.getArtifactType()))) {
            return 0;
        }
        var authority = artifact.getOriginalIndexStorage();
        try {
            NativeIndexDeploymentInputs.requireOriginalJobId(geometry.root(), tenant, artifact.getArtifactId(),
                    artifact.getGeneration(), authority.getRootUri());
            return geometry.authorityFor(authority.getRootUri()).equals(authority) ? geometry.readBytes() : 0;
        } catch (IllegalArgumentException rejected) {
            return 0;
        }
    }

    private boolean qualifiedOperators(List<OperatorBinding> bindings) {
        boolean index = false;
        for (var operator : bindings) {
            if (operator.getArtifactsList().stream().noneMatch(
                    org.pangrova.protocol.v2.ArtifactBinding::hasOriginalIndexStorage)) {
                continue;
            }
            if (operator.getResources().getObjectStoreReadBytes() != geometry.readBytes()
                    || operator.getResources().getObjectStoreWriteBytes() != 0
                    || admittedReadBytes(geometry.tenant(), operator) == 0) return false;
            index = true;
        }
        return index;
    }
}
