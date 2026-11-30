package org.pangrova.generation.codec.format;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.output.GenerationOutput;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.List;

/** Exact revision extension for immutable artifact manifest and range proof identities. */
public final class GenerationRevisionDigest {
    private GenerationRevisionDigest() {}

    /** Appends nothing for historical output-only manifests, preserving every v1 digest. */
    public static void updateManifest(MessageDigest digest, List<GenerationOutput> outputs) {
        if (outputs.stream().noneMatch(output -> output.exactRevision().isPresent())) {
            return;
        }
        update(digest, "artifact-storage-receipts-v2");
        update(digest, Integer.toString(outputs.size()));
        outputs.stream().sorted(Comparator.comparing(GenerationOutput::sourceObjectId)
                .thenComparingInt(GenerationOutput::ordinal).thenComparing(GenerationOutput::objectId))
                .forEach(output -> {
                    update(digest, output.objectId());
                    if (output.exactRevision().isEmpty()) {
                        update(digest, "");
                    } else {
                        fields(output.exactRevision().orElseThrow()).forEach(value -> update(digest, value));
                    }
                });
    }

    static List<String> fields(ExactObjectRevision revision) {
        return List.of(revision.provider().name(), revision.scopeSha256(), revision.objectKey(),
                revision.versionId(), Long.toString(revision.sizeBytes()));
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
