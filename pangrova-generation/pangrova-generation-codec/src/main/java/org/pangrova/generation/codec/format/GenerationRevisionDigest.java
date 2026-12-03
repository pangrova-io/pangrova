package org.pangrova.generation.codec.format;

import org.pangrova.common.file.ArtifactStorageReceiptDigest;
import org.pangrova.generation.api.output.GenerationOutput;

import java.security.MessageDigest;
import java.util.Comparator;
import java.util.List;

/** Adapts canonical generation member order to the shared immutable storage receipt transcript. */
public final class GenerationRevisionDigest {
    // Java String ordering is part of the existing immutable transcript.
    private static final Comparator<GenerationOutput> ORDER = Comparator.comparing(GenerationOutput::sourceObjectId)
            .thenComparingInt(GenerationOutput::ordinal).thenComparing(GenerationOutput::objectId);

    private GenerationRevisionDigest() {}

    static List<GenerationOutput> canonicalOrder(List<GenerationOutput> outputs) {
        return outputs.stream().sorted(ORDER).toList();
    }

    /** Appends both established receipt domains, or nothing for unversioned output-only manifests. */
    public static void updateManifest(MessageDigest digest, List<GenerationOutput> outputs) {
        if (hasReceipts(outputs)) {
            appendOrdered(digest, canonicalOrder(outputs));
        }
    }

    /** Caller has already established the identical canonical order for the main transcript. */
    static void updateOrderedManifest(MessageDigest digest, List<GenerationOutput> ordered) {
        if (hasReceipts(ordered)) {
            appendOrdered(digest, ordered);
        }
    }

    private static boolean hasReceipts(List<GenerationOutput> outputs) {
        return outputs.stream().anyMatch(output -> !output.s3VersionId().isEmpty()
                || output.exactRevision().isPresent());
    }

    private static void appendOrdered(MessageDigest digest, List<GenerationOutput> ordered) {
        var members = ordered.stream().map(output -> new ArtifactStorageReceiptDigest.Member(
                output.objectId(), output.s3VersionId(), output.exactRevision())).toList();
        ArtifactStorageReceiptDigest.appendOrdered(digest, members);
    }
}
