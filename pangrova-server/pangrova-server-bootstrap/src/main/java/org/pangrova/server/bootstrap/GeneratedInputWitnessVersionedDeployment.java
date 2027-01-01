package org.pangrova.server.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.task.admission.GeneratedInputWitnessVersionedRole;

import java.util.HexFormat;

/** Exact independently signed private read geometry; ordinary role proof cannot be reused. */
public final class GeneratedInputWitnessVersionedDeployment {
    private GeneratedInputWitnessVersionedDeployment() {}

    /** One independently signed private read mode per process; ordinary overlay roles remain independent. */
    public static void requireExclusivePrivateMode(boolean local, boolean versioned) {
        if (local && versioned) {
            throw new IllegalArgumentException(
                    "Configure exactly one local or versioned private generated witness mode");
        }
    }

    /** Separate signed digest, including the original credential reference and byte cap. */
    public static String configurationSha256(GeneratedValuesReadConfiguration settings) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.generated-input-witness.versioned-read.v1");
        Sha256Digests.updateUtf8Frame(digest, settings.sha256());
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Verify the independent role before constructing the immutable authority. */
    public static GeneratedInputWitnessVersionedRole role(TrustedReleaseEvidence.VerifiedRole proof,
            GeneratedValuesReadConfiguration settings) {
        proof.requireGeneratedInputWitnessVersionedRead(configurationSha256(settings));
        return new GeneratedInputWitnessVersionedRole(settings.workerId(), settings.tenant(),
                proof.observedArtifacts().inventorySha256(), proof.acceptance().acceptanceSha256(),
                settings.maximumReadBytes(), settings::authorityFor);
    }
}
