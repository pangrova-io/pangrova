package org.pangrova.coordinator.ai.embedding;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Release-owned qualification of the original Native synchronous generated INSERT only. */
@Internal
public final class SynchronousGeneratedWritePolicy {
    private final Optional<Release> release;

    private record Release(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256, Set<ConnectorFormat> formats) {
        Release {
            if (!Sha256Digests.isSha256Hex(coordinatorArtifactSha256)
                    || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
                throw new IllegalArgumentException("Synchronous release requires exact independent evidence digests");
            }
            formats = Set.copyOf(formats);
            if (formats.isEmpty()) throw new IllegalArgumentException("Synchronous release needs qualified formats");
        }
    }

    private SynchronousGeneratedWritePolicy(Optional<Release> release) {
        this.release = release;
    }

    public static SynchronousGeneratedWritePolicy unavailable() {
        return new SynchronousGeneratedWritePolicy(Optional.empty());
    }

    /** Called by a release owner with independently observed actual Coordinator artifact identity. */
    public static SynchronousGeneratedWritePolicy forQualifiedRelease(String runningCoordinatorArtifactSha256,
            String acceptedCoordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String acceptedNativeInventorySha256, Set<ConnectorFormat> formats) {
        var observed = new Release(acceptedCoordinatorArtifactSha256, acceptanceEvidenceSha256,
                acceptedNativeInventorySha256, formats);
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, observed.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Synchronous qualification belongs to another Coordinator artifact");
        }
        return new SynchronousGeneratedWritePolicy(Optional.of(observed));
    }

    Optional<SynchronousGeneratedWrite.Qualification> qualification(ConnectorFormat format) {
        Objects.requireNonNull(format, "format");
        return release.filter(proof -> proof.formats().contains(format)).map(proof ->
                new SynchronousGeneratedWrite.Qualification(proof.coordinatorArtifactSha256(),
                        proof.acceptanceEvidenceSha256(), proof.nativeInventorySha256(), format));
    }
}
