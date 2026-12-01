package org.pangrova.generation.api.dependency;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Canonically ordered dependency set and its stable SHA-256 identity. */
public record GenerationDependencySet(List<GenerationDependency> dependencies, String sha256) {

    private static final Comparator<GenerationDependency> ORDER = Comparator
            .comparing(GenerationDependency::kind, Utf8Order::compareUnsigned)
            .thenComparing(GenerationDependency::id, Utf8Order::compareUnsigned)
            .thenComparing(GenerationDependency::version, Utf8Order::compareUnsigned);

    public GenerationDependencySet {
        dependencies = List.copyOf(dependencies).stream().sorted(ORDER).toList();
        if (dependencies.isEmpty()) {
            throw new IllegalArgumentException("artifact dependency set must not be empty");
        }
        Set<LogicalIdentity> identities = new HashSet<>();
        for (GenerationDependency dependency : dependencies) {
            if (!identities.add(new LogicalIdentity(
                    dependency.kind(), dependency.id()))) {
                throw new IllegalArgumentException(
                        "artifact dependency set contains a duplicate logical identity");
            }
        }
        String actual = digest(dependencies);
        if (sha256 == null || !sha256.matches("[0-9a-fA-F]{64}")
                || !actual.equalsIgnoreCase(sha256)) {
            throw new IllegalArgumentException(
                    "artifact dependency set checksum differs from canonical contents");
        }
        sha256 = actual;
    }

    public static GenerationDependencySet of(List<GenerationDependency> dependencies) {
        List<GenerationDependency> normalized = List.copyOf(dependencies).stream()
                .sorted(ORDER).toList();
        return new GenerationDependencySet(normalized, digest(normalized));
    }

    /** Canonical singleton form used by existing table-snapshot artifact jobs. */
    public static GenerationDependencySet sourceSnapshot(String sourceId, String snapshot) {
        return of(List.of(new GenerationDependency("SOURCE_SNAPSHOT", sourceId, snapshot)));
    }

    /** Exact connector-selected source evidence; the primary source FQN remains separately pinned. */
    public static GenerationDependencySet selectedSourceSnapshot(
            String sourceId, String snapshot, String selectedSourceIdentity) {
        return of(List.of(new GenerationDependency("SOURCE_SNAPSHOT", sourceId, snapshot),
                new GenerationDependency("SOURCE_SELECTION", sourceId, selectedSourceIdentity)));
    }

    /**
     * Only the exact canonical single-source contract proves a selected source.
     * A legacy snapshot singleton or another dependency shape cannot supply
     * the connector-owned identity by inference from a name or snapshot token.
     */
    public Optional<String> selectedSourceIdentity(String sourceId, String snapshot) {
        if (dependencies.size() != 2) {
            return Optional.empty();
        }
        return dependencies.stream().filter(dependency -> dependency.kind().equals("SOURCE_SELECTION")
                        && dependency.id().equals(sourceId))
                .map(GenerationDependency::version)
                .filter(identity -> equals(selectedSourceSnapshot(sourceId, snapshot, identity)))
                .findFirst();
    }

    /** A tabular physical output schema is independent of the artifact format signature. */
    public static GenerationDependencySet sourceSnapshotWithOutputSchema(
            String sourceId, String snapshot, String schemaSha256) {
        if (schemaSha256 == null || !schemaSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Tabular output schema requires a canonical SHA-256 digest");
        }
        return of(List.of(new GenerationDependency("SOURCE_SNAPSHOT", sourceId, snapshot),
                new GenerationDependency("TABULAR_OUTPUT_SCHEMA", "named-struct-v1", schemaSha256)));
    }

    /** Requires the exact canonical tabular schema dependency, not the format contract digest. */
    public boolean hasOutputSchema(String sourceId, String snapshot, String schemaSha256) {
        return equals(sourceSnapshotWithOutputSchema(sourceId, snapshot, schemaSha256));
    }

    private static String digest(List<GenerationDependency> dependencies) {
        if (dependencies.isEmpty()) {
            throw new IllegalArgumentException("artifact dependency set must not be empty");
        }
        MessageDigest digest = Sha256Digests.sha256();
        for (GenerationDependency dependency : dependencies) {
            update(digest, dependency.kind());
            update(digest, dependency.id());
            update(digest, dependency.version());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private record LogicalIdentity(String kind, String id) {}
}
