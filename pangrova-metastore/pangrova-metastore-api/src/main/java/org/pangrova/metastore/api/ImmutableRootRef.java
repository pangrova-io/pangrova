package org.pangrova.metastore.api;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Registered immutable Meta root value, not a provider receipt, privilege or
 * authorization to publish. Original current owner/source/fence/receipt and
 * root comparison remain the selected atomic Meta command's predicates.
 */
@Internal
public record ImmutableRootRef(RootType rootType, Owner owner, int writerSchemaVersion, int formatVersion,
        String semanticRootSha256, ObjectRef object, long memberCount, long requiredFeatures,
        String acceptedSourceSha256, Optional<String> ancestorSha256) {
    public static final int WRITER_SCHEMA_VERSION = 1;
    public static final int FORMAT_VERSION = 1;
    public static final int MAX_ROOT_REF_BYTES = 8192;
    public static final int MAX_SCOPE_BYTES = 128;
    public static final String OBJECT_VERSION_CUSTODY_SCOPE = "system/object-version-custody/v1";
    private static final String ZERO_SHA256 = "0".repeat(64);
    private static final long FEATURE_DATASET_CUSTODY = 16;
    public static final long MANAGED_NATIVE_FEATURES = 256L | 2048L;
    public static final String SOURCE_PUBLICATION_SCOPE = "system/security-source-publication/v1";
    public static final int MAX_NAME_CHARACTERS = 255;
    public static final int MAX_NAME_UTF8 = 4 * MAX_NAME_CHARACTERS;
    private static final long MAX_PHYSICAL_MEMBERS = 500_000;
    private static final long MAX_MEDIA_MEMBERS = 100_000_000;

    public ImmutableRootRef {
        Objects.requireNonNull(rootType);
        Objects.requireNonNull(owner);
        Objects.requireNonNull(object);
        Objects.requireNonNull(ancestorSha256);
        boolean matchingOwner = switch (rootType) {
            case DATASET_PHYSICAL_DIRECTORY, DATASET_EXTERNAL_MEDIA_DIRECTORY -> owner instanceof DatasetOwner;
            case RECEIPT_ARCHIVE_INDEX -> owner instanceof ArchiveOwner;
            case NATIVE_FORMAT_MEMBERSHIP, NATIVE_FORMAT_SLOT_ROSTER -> owner instanceof ManagedFormatOwner nativeOwner
                    && memberCount <= nativeOwner.format().maxMembers() && requiredFeatures == MANAGED_NATIVE_FEATURES;
            case NATIVE_PHYSICAL_NAME_CUSTODY -> owner instanceof NativePhysicalNamesOwner
                    && requiredFeatures == MANAGED_NATIVE_FEATURES;
            case DATASET_CUSTODY_INDEX -> owner instanceof ObjectVersionCustodyOwner;
        };
        if (writerSchemaVersion != WRITER_SCHEMA_VERSION || formatVersion != FORMAT_VERSION
                || !validMemberCount(rootType, memberCount)
                || (rootType == RootType.DATASET_CUSTODY_INDEX && (requiredFeatures & FEATURE_DATASET_CUSTODY) == 0)
                || !matchingOwner) {
            throw invalid();
        }
        requireDigest(semanticRootSha256);
        requireDigest(acceptedSourceSha256);
        ancestorSha256.ifPresent(ImmutableRootRef::requireDigest);
    }

    private static boolean validMemberCount(RootType type, long count) {
        return switch (type) {
            case DATASET_PHYSICAL_DIRECTORY -> count >= 0 && count <= MAX_PHYSICAL_MEMBERS;
            case DATASET_EXTERNAL_MEDIA_DIRECTORY -> count > 0 && count <= MAX_MEDIA_MEMBERS;
            case RECEIPT_ARCHIVE_INDEX, DATASET_CUSTODY_INDEX, NATIVE_FORMAT_MEMBERSHIP,
                    NATIVE_FORMAT_SLOT_ROSTER, NATIVE_PHYSICAL_NAME_CUSTODY -> count > 0;
        };
    }

    /** Explicit feature bit pattern (unsigned on wire); current committed policy is authoritative. */
    public void requireLimits(Limits limits) {
        Objects.requireNonNull(limits);
        object.requireLimit(limits.maxObjectBytes());
        if (memberCount > limits.maxMemberCount() || (requiredFeatures & ~limits.activatedFeatures()) != 0) {
            throw invalid();
        }
    }

    public enum RootType {
        DATASET_PHYSICAL_DIRECTORY(1),
        DATASET_EXTERNAL_MEDIA_DIRECTORY(2),
        RECEIPT_ARCHIVE_INDEX(3),
        NATIVE_FORMAT_MEMBERSHIP(4),
        NATIVE_FORMAT_SLOT_ROSTER(5),
        NATIVE_PHYSICAL_NAME_CUSTODY(6),
        DATASET_CUSTODY_INDEX(7);

        private final int wireTag;

        RootType(int wireTag) { this.wireTag = wireTag; }

        public int wireTag() { return wireTag; }

        /** Reject any root kind not registered by the sole protocol. */
        public static RootType fromWireTag(int tag) {
            return switch (tag) {
                case 1 -> DATASET_PHYSICAL_DIRECTORY;
                case 2 -> DATASET_EXTERNAL_MEDIA_DIRECTORY;
                case 3 -> RECEIPT_ARCHIVE_INDEX;
                case 4 -> NATIVE_FORMAT_MEMBERSHIP;
                case 5 -> NATIVE_FORMAT_SLOT_ROSTER;
                case 6 -> NATIVE_PHYSICAL_NAME_CUSTODY;
                case 7 -> DATASET_CUSTODY_INDEX;
                default -> throw invalid();
            };
        }
    }

    /** Same original domain owner's opaque, exact immutable scope identity. */
    public static final class ScopeId {
        private final byte[] bytes;

        public ScopeId(byte[] bytes) {
            Objects.requireNonNull(bytes);
            if (bytes.length < 1 || bytes.length > MAX_SCOPE_BYTES) throw invalid();
            this.bytes = bytes.clone();
        }

        public byte[] bytes() { return bytes.clone(); }

        @Override public boolean equals(Object other) {
            return other instanceof ScopeId id && Arrays.equals(bytes, id.bytes);
        }

        @Override public int hashCode() { return Arrays.hashCode(bytes); }

        @Override public String toString() { return "ScopeId[identity=REDACTED]"; }
    }

    /** Exact original Dataset lifecycle key, not a native table or object path. */
    public record DatasetVersion(String tenant, String catalog, String schema, String dataset, long version) {
        public DatasetVersion {
            for (String name : List.of(tenant, catalog, schema, dataset)) {
                if (name.isBlank() || name.indexOf('\0') >= 0
                        || name.codePointCount(0, name.length()) > MAX_NAME_CHARACTERS
                        || !StandardCharsets.UTF_8.newEncoder().canEncode(name)
                        || name.getBytes(StandardCharsets.UTF_8).length > MAX_NAME_UTF8) throw invalid();
            }
            if (version <= 0) throw invalid();
        }

        @Override public String toString() { return "DatasetVersion[identity=REDACTED]"; }
    }

    public sealed interface Owner permits DatasetOwner, ArchiveOwner, ManagedFormatOwner,
            ObjectVersionCustodyOwner, NativePhysicalNamesOwner {
        ScopeId scopeId();
    }

    public record DatasetOwner(ScopeId scopeId, DatasetVersion dataset) implements Owner {
        public DatasetOwner {
            Objects.requireNonNull(scopeId);
            Objects.requireNonNull(dataset);
        }
    }

    public record ArchiveOwner(ScopeId scopeId) implements Owner {
        public ArchiveOwner { Objects.requireNonNull(scopeId); }
    }

    public enum NativeFormat {
        ICEBERG(1, 100_000), PAIMON(2, 1_048_576);

        private final int wireTag;
        private final long maxMembers;

        NativeFormat(int wireTag, long maxMembers) {
            this.wireTag = wireTag;
            this.maxMembers = maxMembers;
        }

        public int wireTag() { return wireTag; }

        public long maxMembers() { return maxMembers; }

        /** Returns the exact native format bound to a persisted wire tag. */
        public static NativeFormat fromWireTag(int tag) {
            return switch (tag) {
                case 1 -> ICEBERG;
                case 2 -> PAIMON;
                default -> throw invalid();
            };
        }
    }

    /** Original format/table owner, independent of the object provider and of dataset-level custody. */
    public record ManagedFormatOwner(ScopeId scopeId, NativeFormat format, String stableTableSha256) implements Owner {
        public ManagedFormatOwner {
            requireSourceOwner(scopeId, stableTableSha256);
            Objects.requireNonNull(format);
        }
    }

    public record NativePhysicalNamesOwner(ScopeId scopeId, String exclusiveNamespaceSha256) implements Owner {
        public NativePhysicalNamesOwner { requireSourceOwner(scopeId, exclusiveNamespaceSha256); }
    }

    private static void requireSourceOwner(ScopeId scope, String digest) {
        Objects.requireNonNull(scope);
        requireDigest(digest);
        byte[] sourceScope = SOURCE_PUBLICATION_SCOPE.getBytes(StandardCharsets.US_ASCII);
        if (Sha256Digests.equalSha256(digest, ZERO_SHA256) || !Arrays.equals(scope.bytes(), sourceScope)) {
            throw invalid();
        }
    }

    /** One original global broad object-version custody owner, never a tenant-specific reverse root. */
    public record ObjectVersionCustodyOwner(ScopeId scopeId) implements Owner {
        public ObjectVersionCustodyOwner {
            Objects.requireNonNull(scopeId);
            if (!Arrays.equals(scopeId.bytes(), OBJECT_VERSION_CUSTODY_SCOPE.getBytes(StandardCharsets.US_ASCII))) {
                throw invalid();
            }
        }
    }

    /** Exact original provider version and independently verified whole-object digest. */
    public record ObjectRef(ExactObjectRevision revision, String contentSha256) {
        public ObjectRef {
            Objects.requireNonNull(revision);
            if (revision.sizeBytes() <= 0) throw invalid();
            requireDigest(revision.scopeSha256());
            requireDigest(contentSha256);
        }

        public void requireLimit(long maxObjectBytes) {
            if (maxObjectBytes <= 0 || revision.sizeBytes() > maxObjectBytes) throw invalid();
        }

        @Override public String toString() { return "ObjectRef[identity=REDACTED]"; }
    }

    /** Exact expected target only before original durable START; no immutable version or ACK. */
    public record ObjectTarget(ExactObjectRevision.Target target, String contentSha256) {
        public ObjectTarget {
            Objects.requireNonNull(target);
            if (target.sizeBytes() <= 0) throw invalid();
            requireDigest(target.scopeSha256());
            requireDigest(contentSha256);
        }

        public void requireLimit(long maxObjectBytes) {
            if (maxObjectBytes <= 0 || target.sizeBytes() > maxObjectBytes) throw invalid();
        }

        /** Compare only an independently supplied actual acknowledged object; do not mint an ACK. */
        public void requireMatches(ObjectRef actual, long maxObjectBytes) {
            requireLimit(maxObjectBytes);
            actual.requireLimit(maxObjectBytes);
            var ref = actual.revision();
            if (target.provider() != ref.provider() || target.sizeBytes() != ref.sizeBytes()
                    || !target.scopeSha256().equals(ref.scopeSha256()) || !target.objectKey().equals(ref.objectKey())
                    || !contentSha256.equals(actual.contentSha256())) throw invalid();
        }

        @Override public String toString() { return "ObjectTarget[identity=REDACTED]"; }
    }

    /** Actual selected committed domain policy; not a caller-supplied authorization. */
    public record Limits(long maxObjectBytes, long maxMemberCount, long activatedFeatures) {
        public Limits {
            if (maxObjectBytes <= 0 || maxMemberCount <= 0) throw invalid();
        }
    }

    private static void requireDigest(String value) {
        if (!Sha256Digests.isSha256Hex(value)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid registered immutable Meta root reference");
    }

    @Override public String toString() {
        return "ImmutableRootRef[rootType=" + rootType + ", memberCount=" + memberCount + ", identity=REDACTED]";
    }
}
