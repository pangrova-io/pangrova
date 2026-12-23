package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.server.bootstrap.GeneratedValuesOutputConfiguration;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Independent signed Coordinator admission of exactly one enrolled generated-output Worker process. */
record CoordinatorGeneratedValuesOutputDeployment(GeneratedValuesOutputConfiguration geometry,
        WorkerExecutionIdentity identity, VerifiedRole proof) {
    CoordinatorGeneratedValuesOutputDeployment {
        proof.requireGeneratedValuesOutput(geometry.sha256());
        java.util.Objects.requireNonNull(identity);
    }

    Enrollment enrollment() {
        return new Enrollment(geometry.tenant(), geometry.workerId(), identity,
                proof.observedArtifacts().inventorySha256(), geometry.writeBytes(), geometry::authorityFor);
    }
    record Settings(GeneratedValuesOutputConfiguration.Settings output, WorkerExecutionIdentity identity) {}

    static Optional<CoordinatorGeneratedValuesOutputDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-values-output-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--generated-values-output-release");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-values-output-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Generated values output requires three explicit deployment paths");
        }
        var proof = VerifiedRoleDeployment.verifiedGeneratedValuesOutput(
                key.orElseThrow(), release.orElseThrow(), coordinator, Optional.empty());
        var input = NativeIndexDeploymentInputs.readTypedSettings(settings.orElseThrow(), Settings.class);
        return Optional.of(verified(input, proof));
    }

    static CoordinatorGeneratedValuesOutputDeployment verified(Settings settings, VerifiedRole proof)
            throws IOException {
        var value = settings.output();
        var geometry = new GeneratedValuesOutputConfiguration(value.workerId(), value.tenant(), value.root(),
                value.provider(), value.endpoint(), value.region(), value.routingOptions(),
                CatalogExecutionBinding.parseFrom(value.catalogBinding()), value.writeBytes());
        return new CoordinatorGeneratedValuesOutputDeployment(geometry, settings.identity(), proof);
    }
}
