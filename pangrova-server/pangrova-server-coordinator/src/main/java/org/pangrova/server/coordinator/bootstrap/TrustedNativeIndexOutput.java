package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.Objects;

/** Freezes output from an independently verified deployment; source access and Worker admission remain separate. */
@org.pangrova.common.api.annotation.Internal
public final class TrustedNativeIndexOutput {
    private final NativeIndexOutputConfiguration configuration;
    private final NativeIndexArtifactLayout layout;

    TrustedNativeIndexOutput(
            TrustedReleaseEvidence.VerifiedRole release, NativeIndexOutputConfiguration configuration) {
        this.configuration = Objects.requireNonNull(configuration);
        Objects.requireNonNull(release).requireNativeIndexOutput(configuration.sha256());
        layout = new NativeIndexArtifactLayout(configuration.root());
    }

    ArtifactStorageAuthority freeze(String tenant, NativeIndexArtifactLayout.AttemptIdentity attempt) {
        Objects.requireNonNull(attempt);
        if (!configuration.tenant().equals(tenant) || !attempt.jobId().startsWith(
                "index-build:tenant-" + Sha256Digests.sha256Hex(tenant).substring(0, 32) + ":")) {
            throw new IllegalArgumentException("Native index attempt belongs to another tenant");
        }
        String staging = layout.stagingUri(attempt);
        return configuration.authorityFor(staging);
    }

    long readBytes() { return configuration.readBytes(); }

    long writeBytes() { return configuration.writeBytes(); }

}
