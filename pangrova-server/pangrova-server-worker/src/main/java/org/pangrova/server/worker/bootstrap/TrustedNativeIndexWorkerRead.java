package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.worker.catalog.NativeIndexReadQualification;
import org.pangrova.worker.catalog.NativeIndexReadQualification.OriginalRead;

import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Separate signed reader role for one Worker and one exact index deployment. */
final class TrustedNativeIndexWorkerRead {
    private final NativeIndexOutputConfiguration geometry;
    private final String credentialRef;
    private final Function<String, Map<String, String>> credentials;

    TrustedNativeIndexWorkerRead(TrustedReleaseEvidence.VerifiedRole release, String workerId,
            NativeIndexOutputConfiguration geometry, String credentialRef,
            Function<String, Map<String, String>> credentials) {
        this.geometry = Objects.requireNonNull(geometry);
        this.credentialRef = Objects.requireNonNull(credentialRef);
        this.credentials = Objects.requireNonNull(credentials);
        release.requireNativeIndexRead(configurationSha256(workerId, geometry, credentialRef));
    }

    static String configurationSha256(String workerId, NativeIndexOutputConfiguration geometry, String credentialRef) {
        return NativeIndexDeploymentInputs.readConfigurationSha256(workerId, geometry, credentialRef);
    }

    OriginalRead requireOriginal(TaskRequest task, String planNodeId) {
        var operators = task.getOperatorBindingsList().stream()
                .filter(operator -> operator.getPlanNodeId().equals(planNodeId)).toList();
        if (!geometry.tenant().equals(task.getSecurity().getTenantId()) || operators.size() != 1
                || operators.get(0).getArtifactsCount() != 1) {
            throw new IllegalArgumentException("Native index read lacks its exact published artifact");
        }
        var artifact = operators.get(0).getArtifacts(0);
        String uri = artifact.getOriginalIndexStorage().getRootUri();
        NativeIndexDeploymentInputs.requireOriginalJobId(geometry.root(), geometry.tenant(), artifact.getArtifactId(),
                artifact.getGeneration(), uri);
        var expected = geometry.authorityFor(uri);
        if (!expected.equals(artifact.getOriginalIndexStorage())) {
            throw new IllegalArgumentException("Native index read differs from its original versioned scope");
        }
        return new OriginalRead(geometry.tenant(), expected, geometry.readBytes(), () -> {
            var profile = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, geometry.provider(),
                    geometry.root(), geometry.endpoint(), geometry.region(), credentials.apply(credentialRef),
                    geometry.routingOptions()).profile();
            return NativeIndexReadQualification.readOnlyBinding(
                    geometry.tenant(), geometry.catalog(), geometry.root(), profile);
        });
    }
}
