package org.pangrova.generation.codec.format;

import org.pangrova.common.file.ArtifactStorageReceiptDigest;
import org.pangrova.generation.api.output.GenerationOutput;

import java.security.MessageDigest;
import java.util.Comparator;
import java.util.List;

/** Adapts canonical generation member order to the shared immutable storage receipt transcript. */
public final class GenerationRevisionDigest {
    private GenerationRevisionDigest() {}

    /** Appends both established receipt domains, or nothing for unversioned output-only manifests. */
    public static void updateManifest(MessageDigest digest, List<GenerationOutput> outputs) {
        if (outputs.stream().noneMatch(output -> !output.s3VersionId().isEmpty()
                || output.exactRevision().isPresent())) {
            return;
        }
        var ordered = outputs.stream().sorted(Comparator.comparing(GenerationOutput::sourceObjectId)
                .thenComparingInt(GenerationOutput::ordinal).thenComparing(GenerationOutput::objectId))
                .map(output -> new ArtifactStorageReceiptDigest.Member(
                        output.objectId(), output.s3VersionId(), output.exactRevision())).toList();
        ArtifactStorageReceiptDigest.appendOrdered(digest, ordered);
    }
}
