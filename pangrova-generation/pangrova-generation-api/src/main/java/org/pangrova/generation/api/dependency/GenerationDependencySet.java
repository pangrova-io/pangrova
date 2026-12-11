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
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Canonically ordered dependency set and its stable SHA-256 identity. */
public record GenerationDependencySet(List<GenerationDependency> dependencies, String sha256) {

    public static final int MAX_ORDERED_TABULAR_SOURCES = 16;
    /** Exact empty source marker shared by original generation planning and durable publication. */
    public static final String EMPTY_SOURCE_SNAPSHOT = "pangrova:empty-snapshot";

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
        return sourceSnapshotsWithOutputSchema(Map.of(sourceId, snapshot), schemaSha256);
    }

    /** Exact canonical source vector for ordered tabular output; singleton commitments remain identical. */
    public static GenerationDependencySet sourceSnapshotsWithOutputSchema(
            Map<String, String> snapshots, String schemaSha256) {
        if (schemaSha256 == null || !schemaSha256.matches("[0-9a-f]{64}")
                || snapshots == null || snapshots.isEmpty() || snapshots.size() > MAX_ORDERED_TABULAR_SOURCES) {
            throw new IllegalArgumentException("Tabular output requires a source vector and canonical schema digest");
        }
        var values = new java.util.ArrayList<GenerationDependency>();
        snapshots.forEach((sourceId, snapshot) -> values.add(new GenerationDependency(
                "SOURCE_SNAPSHOT", sourceId, snapshot)));
        values.add(new GenerationDependency("TABULAR_OUTPUT_SCHEMA", "named-struct-v1", schemaSha256));
        return of(values);
    }

    /** Requires the exact canonical tabular schema dependency, not the format contract digest. */
    public boolean hasOutputSchema(String sourceId, String snapshot, String schemaSha256) {
        return hasOutputSchema(Map.of(sourceId, snapshot), schemaSha256);
    }

    public boolean hasOutputSchema(Map<String, String> snapshots, String schemaSha256) {
        return equals(sourceSnapshotsWithOutputSchema(snapshots, schemaSha256));
    }

    /** Exact ordered tabular inputs recovered from an already committed dependency set. */
    public record TabularInputs(Map<String, String> snapshots, String outputSchemaSha256) {
        public TabularInputs {
            snapshots = Map.copyOf(snapshots);
        }
    }

    /**
     * An absent schema role is ordinary non-ordered generation. If present, the set must
     * consist solely of the complete bounded source vector and one canonical schema role.
     */
    public Optional<TabularInputs> tabularInputs() {
        if (dependencies.stream().noneMatch(value -> value.kind().equals("TABULAR_OUTPUT_SCHEMA"))) {
            return Optional.empty();
        }
        String schema = dependencyVersion("TABULAR_OUTPUT_SCHEMA", "named-struct-v1").orElseThrow(
                () -> new IllegalArgumentException("Ordered tabular dependency lacks its canonical schema role"));
        var sources = new java.util.HashMap<String, String>();
        dependencies.stream().filter(value -> value.kind().equals("SOURCE_SNAPSHOT"))
                .forEach(value -> sources.put(value.id(), value.version()));
        if (!hasOutputSchema(sources, schema)) {
            throw new IllegalArgumentException("Ordered tabular dependency differs from its complete source vector");
        }
        return Optional.of(new TabularInputs(sources, schema));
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
