package org.pangrova.coordinator.materialization;

import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.PublicationVerification;
import org.pangrova.materialization.api.port.PublicationVerifier;

/**
 * Verifies that the committed candidate is the exact Native write captured for
 * the attempt anchor.
 *
 * <p>The durable capture row is written by a database trigger before the
 * coordinator can purge the write journal, so an optimistic or reconstructed
 * verdict is impossible: a missing or differing capture fails publication.</p>
 */
public final class NativeCommitPublicationVerifier implements PublicationVerifier {

    private final NativeMaterializationCommits commits;
    private final java.util.Optional<CoordinatorGenerationOutputRetention> outputs;

    public NativeCommitPublicationVerifier(NativeMaterializationCommits commits) {
        this(commits, java.util.Optional.empty());
    }

    NativeCommitPublicationVerifier(NativeMaterializationCommits commits,
            CoordinatorGenerationOutputRetention outputs) {
        this(commits, java.util.Optional.of(outputs));
    }

    private NativeCommitPublicationVerifier(NativeMaterializationCommits commits,
            java.util.Optional<CoordinatorGenerationOutputRetention> outputs) {
        this.commits = java.util.Objects.requireNonNull(commits, "commits");
        this.outputs = java.util.Objects.requireNonNull(outputs, "outputs");
    }

    @Override
    public void verify(PublicationVerification verification) {
        String anchor = verification.attempt().fence().executionAnchor();
        var capture = commits.capture(anchor).orElseThrow(() -> MaterializationException.evidenceMismatch(
                "publication has no native commit capture for anchor " + anchor));
        if (!capture.belongsTo(verification.attempt()) || !capture.matches(verification.evidence())) {
            throw MaterializationException.evidenceMismatch(
                    "commit evidence does not match the native commit for anchor " + anchor);
        }
        outputs.ifPresent(output -> output.acquire(verification, capture));
    }
}
