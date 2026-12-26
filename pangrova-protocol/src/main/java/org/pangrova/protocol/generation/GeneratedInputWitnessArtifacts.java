package org.pangrova.protocol.generation;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Signed generated-value and row-locator pairs with their exact read budget. */
@Internal
public final class GeneratedInputWitnessArtifacts {
    public static final int MAX_ROWS = 4096;
    public static final long MAX_READ_BYTES = 64L * 1024 * 1024;
    private static final int MAX_SOURCE_ID_BYTES = 2048;

    private GeneratedInputWitnessArtifacts() {}

    /** The original resolver's complete signed binding, not authorization to read it. */
    public record Prepared(ArtifactBinding original, long rows, long bytes, Map<String, Pair> pairs) {
        public Prepared {
            pairs = Map.copyOf(pairs);
        }
    }

    /** Validate complete bounded original object pairs before constructing a read request. */
    public static Prepared prepare(ArtifactBinding original) {
        Objects.requireNonNull(original);
        requireOriginal(original);
        if (original.getSplitObjectsCount() == 0 || original.getSplitObjectsCount() > 2 * MAX_ROWS) {
            throw new IllegalArgumentException("Native input proof requires bounded original artifact pairs");
        }
        var pairs = originalPairs(original);
        long rows = 0;
        long bytes = 0;
        for (var pair : pairs.values()) {
            rows += pair.values().getRowCount();
            for (var object : List.of(pair.values(), pair.locators())) {
                if (object.getSizeBytes() > MAX_READ_BYTES - bytes) {
                    throw new IllegalArgumentException("Native input proof exceeds its exact object read budget");
                }
                bytes += object.getSizeBytes();
            }
        }
        return new Prepared(original, rows, bytes, pairs);
    }

    private static void requireOriginal(ArtifactBinding original) {
        if (!original.getUnknownFields().asMap().isEmpty()
                || !"GENERATED_COLUMN_VALUES".equals(original.getArtifactType())
                || !original.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || original.getFormat().getMajorVersion() != 3
                || !original.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || !exactDigest(original.getReadEpoch()) || !boundedId(original.getArtifactId())
                || !exactDigest(original.getGeneration()) || !boundedId(original.getSourceId())
                || !boundedId(original.getSourceSnapshot()) || !checksum(original.getManifestChecksum())
                || !Sha256Digests.equalSha256(original.getReadEpoch(),
                        HexFormat.of().formatHex(original.getManifestChecksum().getDigest().toByteArray()))) {
            throw new IllegalArgumentException("Native input roster requires exact v3 original published generation");
        }
        PublishedGenerationBindingChecksum.verify(original);
        if (original.hasOriginalIndexStorage()) {
            throw new IllegalArgumentException("Native input proof cannot borrow original index storage authority");
        }
    }

    private static Map<String, Pair> originalPairs(ArtifactBinding original) {
        var values = new HashMap<String, ArtifactObject>();
        var locators = new HashMap<String, ArtifactObject>();
        var ids = new HashSet<String>();
        long rows = 0;
        for (var object : original.getSplitObjectsList()) {
            requireOriginalObject(object, ids);
            requireStorageIdentity(original, object);
            if (object.getObjectRole().equals("GENERATED_VALUES") && object.getOrdinal() == 0) {
                rows += object.getRowCount();
                if (rows > MAX_ROWS || values.putIfAbsent(object.getSourceObjectId(), object) != null) {
                    throw new IllegalArgumentException(
                            "Native input roster has duplicate or oversized original vector objects");
                }
            } else if (object.getObjectRole().equals("ROW_LOCATORS") && object.getOrdinal() == 1) {
                if (locators.putIfAbsent(object.getSourceObjectId(), object) != null) {
                    throw new IllegalArgumentException("Native input roster has duplicate original locator objects");
                }
            } else {
                throw new IllegalArgumentException("Native input roster has an unknown object role");
            }
        }
        if (values.isEmpty() || !values.keySet().equals(locators.keySet())) {
            throw new IllegalArgumentException("Native input roster lacks an original object pair");
        }
        var result = new HashMap<String, Pair>();
        values.forEach((source, value) -> {
            var position = locators.get(source);
            if (position.getRowCount() != value.getRowCount()) {
                throw new IllegalArgumentException("Native input roster original object rows disagree");
            }
            if (original.hasOriginalGeneratedValuesStorage()) {
                GeneratedValueOutputStorageContract.requirePublishedPair(
                        original.getOriginalGeneratedValuesStorage(), List.of(value, position));
            }
            result.put(source, new Pair(value, position));
        });
        return result;
    }

    private static void requireOriginalObject(ArtifactObject object, java.util.Set<String> ids) {
        if (!object.getUnknownFields().asMap().isEmpty()
                || !boundedId(object.getSourceObjectId()) || !boundedId(object.getObjectId())
                || !ids.add(object.getObjectId()) || object.getRowCount() <= 0
                || object.getRowCount() > MAX_ROWS || object.getSizeBytes() <= 0
                || !checksum(object.getChecksum())
                || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT) {
            throw new IllegalArgumentException(
                    "Native input roster has malformed original object identity or extent");
        }
    }

    private static void requireStorageIdentity(ArtifactBinding original, ArtifactObject object) {
        if (original.hasOriginalGeneratedValuesStorage()) {
            GeneratedValueOutputStorageContract.requirePublishedObject(
                    original.getOriginalGeneratedValuesStorage(), object);
            return;
        }
        String location = object.getOpaqueUri();
        if (location.startsWith("s3://") || location.startsWith("oss://")) {
            // The existing signed index scope is not authority for generated values.
            // Remote generated proof remains closed until its own exact output/read grant exists.
            throw new IllegalArgumentException(
                    "Native remote input proof requires its original qualified provider version");
        }
        // This only validates the shape of the original local object reference.
        // The actual Worker materialization must still authorize the local root.
        var path = location.startsWith("file:") ? java.nio.file.Path.of(java.net.URI.create(location))
                : java.nio.file.Path.of(location);
        if (!path.isAbsolute() || !path.normalize().equals(path)) {
            throw new IllegalArgumentException(
                    "Native input proof requires a qualified remote or original absolute local object");
        }
    }

    private static boolean checksum(Checksum value) {
        return value.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256 && value.getDigest().size() == 32;
    }

    private static boolean boundedId(String id) {
        return id != null && !id.isBlank() && StandardCharsets.UTF_8.newEncoder().canEncode(id)
                && id.getBytes(StandardCharsets.UTF_8).length <= MAX_SOURCE_ID_BYTES;
    }

    private static boolean exactDigest(String value) {
        return Sha256Digests.isSha256Hex(value);
    }

    public record Pair(ArtifactObject values, ArtifactObject locators) {}
}
