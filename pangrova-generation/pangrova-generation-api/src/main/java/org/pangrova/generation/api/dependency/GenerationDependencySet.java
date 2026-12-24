package org.pangrova.generation.api.dependency;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;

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

    private static final String GENERATED_VECTOR_PREFIX = "GENERATED_VECTOR_";
    private static final int GENERATED_VECTOR_DEPENDENCY_ROLES = 10;
    private static final int MAX_GENERATED_ARTIFACT_ID_LENGTH = 2048;
    private static final int MAX_GENERATED_TARGET_COLUMN_LENGTH = 128;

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
        if (dependencies.stream().anyMatch(dependency -> dependency.kind().startsWith(GENERATED_VECTOR_PREFIX))) {
            var snapshots = dependencies.stream().filter(dependency -> dependency.kind().equals("SOURCE_SNAPSHOT"))
                    .toList();
            if (snapshots.size() != 1 || readNativeGeneratedVector(dependencies,
                    snapshots.get(0).id(), snapshots.get(0).version()).isEmpty()) {
                throw new IllegalArgumentException("Incomplete or noncanonical native generated-vector dependency");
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

    /** Exact generated VECTOR input publication, distinct from a native physical source proof. */
    public record GeneratedVectorPublication(String artifactId, String generation, String manifestSha256,
            String targetColumn, String schemaSha256, String generatedColumnsSha256,
            String modelArtifactSha256, String modelSignatureSha256) {
        public GeneratedVectorPublication {
            if (!bounded(artifactId, MAX_GENERATED_ARTIFACT_ID_LENGTH)
                    || !bounded(targetColumn, MAX_GENERATED_TARGET_COLUMN_LENGTH)
                    || !Sha256Digests.isSha256Hex(generation) || !Sha256Digests.isSha256Hex(manifestSha256)
                    || !Sha256Digests.isSha256Hex(schemaSha256) || !Sha256Digests.isSha256Hex(generatedColumnsSha256)
                    || !Sha256Digests.isSha256Hex(modelArtifactSha256)
                    || !Sha256Digests.isSha256Hex(modelSignatureSha256)) {
                throw new IllegalArgumentException("Native generated-vector input requires exact retained publication");
            }
        }
    }

    /** Canonical source and generated publication identity; this alone is not a Worker read or retention grant. */
    public record NativeGeneratedVectorIdentity(NativeSourceIdentity source, GeneratedVectorPublication publication) {
        public NativeGeneratedVectorIdentity {
            java.util.Objects.requireNonNull(source, "source");
            java.util.Objects.requireNonNull(publication, "publication");
        }
    }

    private static boolean bounded(String value, int bytes) {
        return value != null && !value.isBlank() && StandardCharsets.UTF_8.newEncoder().canEncode(value)
                && value.getBytes(StandardCharsets.UTF_8).length <= bytes
                && value.codePoints().noneMatch(Character::isISOControl);
    }

    /** Explicit composite; the original three-role nativeSourceIdentity remains strictly distinct. */
    public static GenerationDependencySet nativeGeneratedVectorSourceSnapshot(
            String sourceId, String snapshot, NativeGeneratedVectorIdentity identity) {
        return of(generatedVectorRoles(sourceId, snapshot, identity));
    }

    /** Only a complete canonical typed composite can describe the original generated VECTOR input publication. */
    public Optional<NativeGeneratedVectorIdentity> nativeGeneratedVectorIdentity(String sourceId, String snapshot) {
        return readNativeGeneratedVector(dependencies, sourceId, snapshot);
    }

    /** Composite dependency metadata is a VECTOR_INDEX BUILD contract, not a generic generation input. */
    public void requireNativeGeneratedVectorArtifactScope(String artifactType,
            GenerationExecutionKind executionKind,
            String sourceId, String sourceSnapshot) {
        if (dependencies.stream().noneMatch(role -> role.kind().startsWith(GENERATED_VECTOR_PREFIX))) return;
        if (!GenerationOutputTypeIds.VECTOR_INDEX.equals(artifactType)
                || executionKind != GenerationExecutionKind.BUILD
                || nativeGeneratedVectorIdentity(sourceId, sourceSnapshot).isEmpty()) {
            throw new IllegalArgumentException(
                    "Composite generated-vector dependencies require the original VECTOR_INDEX BUILD");
        }
    }

    private static List<GenerationDependency> generatedVectorRoles(
            String sourceId, String snapshot, NativeGeneratedVectorIdentity identity) {
        var publication = identity.publication();
        var roles = new java.util.ArrayList<>(
                nativeSourceSnapshot(sourceId, snapshot, identity.source()).dependencies());
        roles.add(new GenerationDependency("GENERATED_VECTOR_TARGET", sourceId, publication.targetColumn()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_ARTIFACT",
                publication.artifactId(), publication.generation()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_MANIFEST",
                publication.artifactId(), publication.manifestSha256()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_SCHEMA", sourceId, publication.schemaSha256()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_DECLARATION",
                sourceId, publication.generatedColumnsSha256()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_MODEL_ARTIFACT",
                publication.artifactId(), publication.modelArtifactSha256()));
        roles.add(new GenerationDependency("GENERATED_VECTOR_MODEL_SIGNATURE",
                publication.artifactId(), publication.modelSignatureSha256()));
        return roles.stream().sorted(ORDER).toList();
    }

    private static Optional<NativeGeneratedVectorIdentity> readNativeGeneratedVector(
            List<GenerationDependency> roles, String sourceId, String snapshot) {
        if (roles.size() != GENERATED_VECTOR_DEPENDENCY_ROLES) return Optional.empty();
        var artifacts = roles.stream().filter(role -> role.kind().equals("GENERATED_VECTOR_ARTIFACT")).toList();
        if (artifacts.size() != 1) return Optional.empty();
        var artifact = artifacts.get(0);
        try {
            var source = new NativeSourceIdentity(version(roles, "SOURCE_SELECTION", sourceId),
                    version(roles, "SOURCE_OWNER", sourceId));
            var publication = new GeneratedVectorPublication(artifact.id(), artifact.version(),
                    version(roles, "GENERATED_VECTOR_MANIFEST", artifact.id()),
                    version(roles, "GENERATED_VECTOR_TARGET", sourceId),
                    version(roles, "GENERATED_VECTOR_SCHEMA", sourceId),
                    version(roles, "GENERATED_VECTOR_DECLARATION", sourceId),
                    version(roles, "GENERATED_VECTOR_MODEL_ARTIFACT", artifact.id()),
                    version(roles, "GENERATED_VECTOR_MODEL_SIGNATURE", artifact.id()));
            var identity = new NativeGeneratedVectorIdentity(source, publication);
            return roles.equals(generatedVectorRoles(sourceId, snapshot, identity))
                    ? Optional.of(identity) : Optional.empty();
        } catch (IllegalArgumentException invalid) {
            return Optional.empty();
        }
    }

    private static String version(List<GenerationDependency> roles, String kind, String id) {
        return roles.stream().filter(role -> role.kind().equals(kind) && role.id().equals(id))
                .map(GenerationDependency::version).findFirst().orElse(null);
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

    /** Logical vector ordinals and dimensions are a separate, additional immutable commitment. */
    public static GenerationDependencySet sourceSnapshotsWithTypedOutputSchema(
            Map<String, String> snapshots, String schemaSha256, String logicalSha256) {
        if (logicalSha256 == null || !logicalSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Typed tabular output requires its exact logical digest");
        }
        var values = new java.util.ArrayList<>(sourceSnapshotsWithOutputSchema(snapshots, schemaSha256).dependencies());
        values.add(new GenerationDependency("TABULAR_OUTPUT_LOGICAL_TYPES", "vector-ordinals-v1", logicalSha256));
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
    public record TabularInputs(Map<String, String> snapshots, String outputSchemaSha256,
                                Optional<String> logicalTypesSha256) {
        public TabularInputs {
            snapshots = Map.copyOf(snapshots);
            java.util.Objects.requireNonNull(logicalTypesSha256);
        }
    }

    /**
     * An absent schema role is ordinary non-ordered generation. If present, the set must
     * consist solely of the complete bounded source vector and one canonical schema role.
     */
    public Optional<TabularInputs> tabularInputs() {
        if (dependencies.stream().noneMatch(value -> value.kind().equals("TABULAR_OUTPUT_SCHEMA"))) {
            if (dependencies.stream().anyMatch(value -> value.kind().equals("TABULAR_OUTPUT_LOGICAL_TYPES"))) {
                throw new IllegalArgumentException("Typed tabular dependencies cannot omit their physical schema");
            }
            return Optional.empty();
        }
        String schema = dependencyVersion("TABULAR_OUTPUT_SCHEMA", "named-struct-v1").orElseThrow(
                () -> new IllegalArgumentException("Ordered tabular dependency lacks its canonical schema role"));
        var sources = new java.util.HashMap<String, String>();
        dependencies.stream().filter(value -> value.kind().equals("SOURCE_SNAPSHOT"))
                .forEach(value -> sources.put(value.id(), value.version()));
        var logical = dependencyVersion("TABULAR_OUTPUT_LOGICAL_TYPES", "vector-ordinals-v1");
        var expected = logical.map(value -> sourceSnapshotsWithTypedOutputSchema(sources, schema, value))
                .orElseGet(() -> sourceSnapshotsWithOutputSchema(sources, schema));
        if (!equals(expected)) {
            throw new IllegalArgumentException("Ordered tabular dependency differs from its complete source vector");
        }
        return Optional.of(new TabularInputs(sources, schema, logical));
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
