package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;

/** Loads only explicitly qualified retirement settings from the Coordinator's trusted deployment. */
record CoordinatorNativeIndexRetirementDeployment(
        VerifiedRole proof, NativeIndexOutputConfiguration geometry, String credentialRef) {
    CoordinatorNativeIndexRetirementDeployment {
        proof.requireNativeIndexRetirement(TrustedNativeIndexRetirement.configurationSha256(geometry, credentialRef));
    }

    static Optional<CoordinatorNativeIndexRetirementDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-retirement-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--native-index-retirement-release");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-retirement-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Index retirement requires three independent explicit deployment paths");
        }
        var proof = VerifiedRoleDeployment.verifiedNativeIndexRetirement(
                key.orElseThrow(), release.orElseThrow(), coordinator);
        var loaded = NativeIndexDeploymentInputs.readSettings(settings.orElseThrow());
        return Optional.of(new CoordinatorNativeIndexRetirementDeployment(
                proof, loaded.geometry(), loaded.credentialRef()));
    }

    Map<String, String> resolveCredential(String requestedRef, SecretResolver resolver) {
        if (!credentialRef.equals(requestedRef)) {
            throw new IllegalArgumentException("Unexpected Native index retirement credential reference");
        }
        return NativeIndexDeploymentInputs.resolve(resolver, geometry.tenant(), requestedRef);
    }
}
