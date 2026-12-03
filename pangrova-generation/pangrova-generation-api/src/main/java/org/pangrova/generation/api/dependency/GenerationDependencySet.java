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

    /** Canonical Native source selection and its independently proven physical owner. */
    public static GenerationDependencySet nativeSourceSnapshot(
            String sourceId, String snapshot, NativeSourceIdentity source) {
        return of(List.of(new GenerationDependency("SOURCE_SNAPSHOT", sourceId, snapshot),
                new GenerationDependency("SOURCE_SELECTION", sourceId, source.selectedIdentity()),
                new GenerationDependency("SOURCE_OWNER", sourceId, source.ownerIdentity())));
    }

    /** Only the exact canonical three-role Native dependency can establish a physical owner. */
    public Optional<NativeSourceIdentity> nativeSourceIdentity(String sourceId, String snapshot) {
        if (dependencies.size() != 3) return Optional.empty();
        String selected = dependencyVersion("SOURCE_SELECTION", sourceId).orElse(null);
        String owner = dependencyVersion("SOURCE_OWNER", sourceId).orElse(null);
        if (selected == null || owner == null || !owner.matches("[0-9a-f]{64}")) return Optional.empty();
        var source = new NativeSourceIdentity(selected, owner);
        return equals(nativeSourceSnapshot(sourceId, snapshot, source)) ? Optional.of(source) : Optional.empty();
    }

    private Optional<String> dependencyVersion(String kind, String sourceId) {
        return dependencies.stream().filter(value -> value.kind().equals(kind) && value.id().equals(sourceId))
                .map(GenerationDependency::version).findFirst();
    }

    /** Immutable source proof used by Native production, publication and query consumption. */
    public record NativeSourceIdentity(String selectedIdentity, String ownerIdentity) {
        public NativeSourceIdentity {
            if (selectedIdentity == null || selectedIdentity.isBlank()
                    || ownerIdentity == null || !ownerIdentity.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Native source requires exact selected and physical owner evidence");
            }
        }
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
