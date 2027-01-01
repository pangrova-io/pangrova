package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.api.ImmutableRootRef.ArchiveOwner;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetOwner;
import org.pangrova.metastore.api.ImmutableRootRef.DatasetVersion;
import org.pangrova.metastore.api.ImmutableRootRef.Limits;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectVersionCustodyOwner;
import org.pangrova.metastore.api.ImmutableRootRef.RootType;
import org.pangrova.metastore.api.ImmutableRootRef.ScopeId;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ImmutableRootRefCodecTest {
    static final Limits LIMITS = new Limits(8 * 1024 * 1024, 100_000_000, 31);
    private static final List<String> ROOTS = List.of(
            "71cf7f670b70f4a43ae06535c4ddba413c9b813c77ba7594257077e4fa3dee2b",
            "216487fd452c957f87cf8557abc51454530756269e3b4e3400b12c35901cf8bb",
            "d88b50957620f4c7716a9312e07501d556d9cd1e8dcbe7270610b90d0cced657",
            "14c3247134b9d2a13df07ea6cffe187c3fefd448e109a905b0b6f4cfad589365");
    private static final List<String> TARGETS = List.of(
            "b9c4d9361ea534399abf555934a6434dc8e3facd3ce5b78d671e584f7f8585c4",
            "1f175f08e71165710544e758fd723bb500d4c47b5300fd7ee101a2b7965631fc",
            "b9c4d9361ea534399abf555934a6434dc8e3facd3ce5b78d671e584f7f8585c4",
            "1f175f08e71165710544e758fd723bb500d4c47b5300fd7ee101a2b7965631fc");

    static ImmutableRootRef root(int n) {
        RootType kind = n == 4 ? RootType.DATASET_CUSTODY_INDEX : RootType.fromWireTag(n);
        ImmutableRootRef.Owner owner = n == 4 ? new ObjectVersionCustodyOwner(
                new ScopeId(ImmutableRootRef.OBJECT_VERSION_CUSTODY_SCOPE.getBytes(StandardCharsets.US_ASCII)))
                : n == 3 ? new ArchiveOwner(new ScopeId(new byte[]{0, 2, (byte) 254}))
                : new DatasetOwner(new ScopeId(new byte[]{0, 1, (byte) 255}),
                        new DatasetVersion("租户", "catalog", "schema", "dataset", 7));
        var object = new ObjectRef(new ExactObjectRevision(n == 2 || n == 4 ? StorageType.OSS : StorageType.S3,
                "01".repeat(32), "immutable/对象", "actual-version", 372), "02".repeat(32));
        return new ImmutableRootRef(kind, owner, 1, 1, "03".repeat(32), object, n == 1 ? 0 : 17, n == 4 ? 16 : 2,
                "04".repeat(32), n == 1 ? Optional.empty() : Optional.of((n == 2 ? "05" : n == 3 ? "06" : "07").repeat(32)));
    }

    static ObjectTarget target(ImmutableRootRef ref) {
        var object = ref.object().revision();
        return new ObjectTarget(new ExactObjectRevision.Target(object.provider(), object.scopeSha256(),
                object.objectKey(), object.sizeBytes()), ref.object().contentSha256());
    }

    @Test
    void allRegisteredExactRustGoldenRootsAndTargets() throws Exception {
        int[] lengths = {286, 318, 268, 297};
        for (int n = 1; n <= 4; n++) {
            var original = root(n);
            byte[] bytes = ImmutableRootRefCodec.encode(original, LIMITS);
            assertEquals(lengths[n - 1], bytes.length);
            assertEquals(ROOTS.get(n - 1), ImmutableRootRefCodec.commitment(original, LIMITS));
            assertEquals(original, ImmutableRootRefCodec.decode(bytes, LIMITS));
            assertNotEquals(original.semanticRootSha256(), ROOTS.get(n - 1));
            assertNotEquals(original.object().contentSha256(), ROOTS.get(n - 1));
            var target = target(original);
            byte[] encoded = ImmutableRootRefCodec.encodeTarget(target, LIMITS.maxObjectBytes());
            assertEquals(91, encoded.length);
            assertEquals(TARGETS.get(n - 1), Sha256Digests.sha256Hex(encoded));
            assertEquals(target, ImmutableRootRefCodec.decodeTarget(encoded, LIMITS.maxObjectBytes()));
            target.requireMatches(original.object(), LIMITS.maxObjectBytes());
            assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(encoded, LIMITS));
        }
    }

    @Test
    void unknownTypeFormatFeatureOwnerAndNoncanonicalBytesFailClosed() {
        var original = root(2);
        byte[] bytes = ImmutableRootRefCodec.encode(original, LIMITS);
        int prefix = "PANGROVA-META-IMMUTABLE-ROOT-REF-V17\0".getBytes(StandardCharsets.US_ASCII).length;
        byte[] unknown = bytes.clone();
        unknown[prefix] = 99;
        assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(unknown, LIMITS));
        byte[] trailing = Arrays.copyOf(bytes, bytes.length + 1);
        assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(trailing, LIMITS));
        byte[] wrongPresence = bytes.clone();
        wrongPresence[bytes.length - 33] = 2;
        assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(wrongPresence, LIMITS));
        var inactive = new Limits(LIMITS.maxObjectBytes(), LIMITS.maxMemberCount(), 1);
        assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(bytes, inactive));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef(original.rootType(),
                new ArchiveOwner(original.owner().scopeId()), 1, 1, original.semanticRootSha256(), original.object(),
                original.memberCount(), original.requiredFeatures(), original.acceptedSourceSha256(), original.ancestorSha256()));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef(original.rootType(), original.owner(),
                2, 1, original.semanticRootSha256(), original.object(), original.memberCount(), original.requiredFeatures(),
                original.acceptedSourceSha256(), original.ancestorSha256()));
    }

    @Test
    void nativeOwnersRequireNonzeroCanonicalIdentityInTheSourceScope() {
        var source = new ScopeId(ImmutableRootRef.SOURCE_PUBLICATION_SCOPE.getBytes(StandardCharsets.US_ASCII));
        var other = new ScopeId(ImmutableRootRef.OBJECT_VERSION_CUSTODY_SCOPE.getBytes(StandardCharsets.US_ASCII));
        String zero = "0".repeat(64);
        String lastBit = "0".repeat(63) + "1";
        var format = ImmutableRootRef.NativeFormat.ICEBERG;
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef.ManagedFormatOwner(source, format, zero));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef.NativePhysicalNamesOwner(source, zero));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef.NativePhysicalNamesOwner(source, "A".repeat(64)));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef.ManagedFormatOwner(other, format, lastBit));
        assertEquals(lastBit, new ImmutableRootRef.ManagedFormatOwner(source, format, lastBit).stableTableSha256());
        assertEquals(lastBit, new ImmutableRootRef.NativePhysicalNamesOwner(source, lastBit).exclusiveNamespaceSha256());
    }

    @Test
    void registeredTypesRoundTripTheSameCanonicalBytesAsRust() throws Exception {
        var limits = new Limits(8 * 1024 * 1024, 100_000_000, 31 | ImmutableRootRef.MANAGED_NATIVE_FEATURES);
        var input = getClass().getResourceAsStream("/immutable-root-wire-registry.tsv");
        try (var rows = new BufferedReader(new InputStreamReader(
                java.util.Objects.requireNonNull(input), StandardCharsets.US_ASCII))) {
            var vectors = rows.lines().toList();
            assertEquals(10, vectors.size());
            for (String row : vectors) {
                String[] fields = row.split("\t", -1);
                int tag = Integer.parseInt(fields[1]);
                byte[] bytes = HexFormat.of().parseHex(fields[3]);
                if (tag == 0) {
                    assertThrows(IllegalArgumentException.class, () -> ImmutableRootRefCodec.decode(bytes, limits));
                    continue;
                }
                var decoded = ImmutableRootRefCodec.decode(bytes, limits);
                assertEquals(tag, decoded.rootType().wireTag());
                if (tag == 4 || tag == 5) {
                    var owner = (ImmutableRootRef.ManagedFormatOwner) decoded.owner();
                    assertEquals(Integer.parseInt(fields[2]), owner.format().wireTag());
                    assertEquals("07".repeat(32), owner.stableTableSha256());
                }
                assertArrayEquals(bytes, ImmutableRootRefCodec.encode(decoded, limits));
            }
        }
    }

    @Test
    void targetDoesNotMintVersionAndEveryOriginalFactMustMatch() {
        var original = root(1);
        var target = target(original);
        var ref = original.object().revision();
        var changed = new ObjectRef(new ExactObjectRevision(ref.provider(), ref.scopeSha256(), ref.objectKey(),
                ref.versionId(), ref.sizeBytes() + 1), original.object().contentSha256());
        assertThrows(IllegalArgumentException.class, () -> target.requireMatches(changed, LIMITS.maxObjectBytes()));
        var wrongScope = new ObjectRef(new ExactObjectRevision(ref.provider(), "09".repeat(32), ref.objectKey(),
                ref.versionId(), ref.sizeBytes()), original.object().contentSha256());
        assertThrows(IllegalArgumentException.class, () -> target.requireMatches(wrongScope, LIMITS.maxObjectBytes()));
        assertThrows(IllegalArgumentException.class, () -> new ExactObjectRevision(ref.provider(), ref.scopeSha256(),
                ref.objectKey(), "null", ref.sizeBytes()));
        var wrongDigest = new ObjectRef(ref, "09".repeat(32));
        assertThrows(IllegalArgumentException.class, () -> target.requireMatches(wrongDigest, LIMITS.maxObjectBytes()));
        // The value only compares expected target and exact actual version shape;
        // the real durable ACK owner selects the original acknowledged version.
        var another = new ObjectRef(new ExactObjectRevision(ref.provider(), ref.scopeSha256(), ref.objectKey(),
                "different-valid-version", ref.sizeBytes()), original.object().contentSha256());
        target.requireMatches(another, LIMITS.maxObjectBytes());
    }

    @Test
    void custodyIndexRejectsTenantScopeOtherDomainAndEmptyPointer() {
        var original = root(4);
        assertThrows(IllegalArgumentException.class,
                () -> new ObjectVersionCustodyOwner(new ScopeId("tenant".getBytes(StandardCharsets.US_ASCII))));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef(original.rootType(),
                new ArchiveOwner(original.owner().scopeId()), 1, 1, original.semanticRootSha256(), original.object(),
                original.memberCount(), original.requiredFeatures(), original.acceptedSourceSha256(), original.ancestorSha256()));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef(original.rootType(), original.owner(),
                1, 1, original.semanticRootSha256(), original.object(), 0, original.requiredFeatures(),
                original.acceptedSourceSha256(), original.ancestorSha256()));
        assertThrows(IllegalArgumentException.class, () -> new ImmutableRootRef(original.rootType(), original.owner(),
                1, 1, original.semanticRootSha256(), original.object(), original.memberCount(), 8,
                original.acceptedSourceSha256(), original.ancestorSha256()));
    }

    @Test
    void largestOriginalIdentityFitsAndScopeIsImmutable() throws Exception {
        var original = root(2);
        String name = "\uD800\uDC00".repeat(255);
        byte[] scope = new byte[128];
        var owner = new DatasetOwner(new ScopeId(scope), new DatasetVersion(name, name, name, name, Long.MAX_VALUE));
        scope[0] = 1;
        assertArrayEquals(new byte[128], owner.scopeId().bytes());
        var object = new ObjectRef(new ExactObjectRevision(StorageType.OSS, "01".repeat(32), "k".repeat(1024),
                "v".repeat(1024), 372), "02".repeat(32));
        var max = new ImmutableRootRef(original.rootType(), owner, 1, 1, original.semanticRootSha256(), object,
                100_000_000, original.requiredFeatures(), original.acceptedSourceSha256(), original.ancestorSha256());
        byte[] bytes = ImmutableRootRefCodec.encode(max, LIMITS);
        assertTrue(bytes.length < ImmutableRootRef.MAX_ROOT_REF_BYTES);
        assertEquals(max, ImmutableRootRefCodec.decode(bytes, LIMITS));
    }
}
