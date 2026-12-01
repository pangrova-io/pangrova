package org.pangrova.filesystem.api.object;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.profile.StorageLocationUri;

/**
 * Resolved rooting of a Volume or Stage inside one storage profile.
 *
 * <p>{@code baseKey} is the bucket-relative prefix owned by the space. Paths
 * supplied by users are relative to that prefix; {@link #key(String)} is the only
 * supported way to build an object key so traversal and separator tricks are
 * rejected before any storage call.</p>
 */
@Experimental
public record ObjectLocation(StorageProfile profile, String baseKey) {
    private static final int MAX_ROUTING_FIELD_LENGTH = 8192;

    public ObjectLocation {
        Objects.requireNonNull(profile, "profile must not be null");
        baseKey = normalizeBase(baseKey, profile);
    }

    /** One canonical object-root route for independently resolved control and execution scopes. */
    public static ObjectLocation forRoot(String scopeName, StorageType provider, String rootUri,
            String endpoint, String region, Map<String, String> credentials, Map<String, String> options) {
        URI root = StorageLocationUri.parse(rootUri);
        String path = root.getRawPath();
        if ((provider != StorageType.S3 && provider != StorageType.OSS)
                || root.getHost() == null || path == null
                || !path.startsWith("/") || !root.normalize().equals(root) || path.contains("//")) {
            throw invalid("Exact object root requires a canonical remote URI");
        }
        String prefix = path.substring(1).replaceAll("/+$", "");
        var profile = new StorageProfile(scopeName, provider, root.getRawAuthority(), prefix,
                endpoint, region, credentials, options);
        if (prefix.isEmpty() || !profile.matchesScheme(root.getScheme()) || !profile.isKeyWithinPrefix(prefix)) {
            throw invalid("Exact object root differs from its provider and canonical key");
        }
        return new ObjectLocation(profile, prefix);
    }

    /** Resolves a user path to a bucket key, rejecting unsafe segments. */
    public String key(String path) {
        if (path == null) {
            throw invalid("path must not be null");
        }
        String relative = path.startsWith("/") ? path.substring(1) : path;
        if (relative.isEmpty()) {
            return baseKey;
        }
        if (relative.indexOf('%') >= 0 || relative.indexOf('\\') >= 0
                || relative.indexOf('?') >= 0 || relative.indexOf('#') >= 0) {
            throw invalid("path contains a reserved character: " + path);
        }
        for (String segment : relative.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw invalid("path contains an unsafe segment: " + path);
            }
        }
        String key = baseKey.isEmpty() ? relative : baseKey + "/" + relative;
        if (!profile.isKeyWithinPrefix(key)) {
            throw invalid("path escapes the configured storage prefix: " + path);
        }
        return key;
    }

    /** Construct a receipt only from metadata observed by this location's admitted provider. */
    ExactObjectRevision observedRevision(FileStat observed) {
        if (observed.immutableVersionId() == null) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Provider did not prove an immutable object version");
        }
        return exactRevision(observed.path(), observed.immutableVersionId(), observed.size());
    }

    /**
     * Reconstruct an identity from a previously admitted immutable-version record.
     * This does not observe the provider or prove that the historical object still exists.
     */
    public ExactObjectRevision exactRevision(String relativePath, String admittedVersionId, long admittedSizeBytes) {
        String objectKey = exactKey(relativePath);
        return new ExactObjectRevision(profile.type(), revisionScopeSha256(), objectKey,
                admittedVersionId, admittedSizeBytes);
    }

    /** Validate the complete version-independent receipt identity before a reserved object write. */
    public ExactObjectRevision.Target exactTarget(String relativePath, long sizeBytes) {
        String objectKey = exactKey(relativePath);
        return new ExactObjectRevision.Target(profile.type(), revisionScopeSha256(), objectKey, sizeBytes);
    }

    private String exactKey(String relativePath) {
        if (relativePath == null || relativePath.isEmpty() || relativePath.startsWith("/")) {
            throw invalid("Exact object identity requires a nonempty relative path");
        }
        return key(relativePath);
    }

    /** Resolve a previously admitted exact revision within this same non-secret routing scope. */
    public String requireRevisionPath(StorageType accessorProvider, ExactObjectRevision revision) {
        if (accessorProvider != profile.type() || revision.provider() != accessorProvider
                || !Sha256Digests.equalSha256(revision.scopeSha256(), revisionScopeSha256())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Object revision belongs to a different storage authority");
        }
        String prefix = baseKey.isEmpty() ? "" : baseKey + "/";
        if (!revision.objectKey().startsWith(prefix)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Object revision is outside its admitted root");
        }
        String path = revision.objectKey().substring(prefix.length());
        if (path.isEmpty() || !key(path).equals(revision.objectKey())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                    "Object revision key does not match its admitted root");
        }
        return path;
    }

    /**
     * Versioned deterministic fingerprint of literal routing and scope. No credentials are included:
     * a credential rotation does not change the object identity. Shared by exact revisions,
     * scoped version listings and independently resolved artifact roots; not an authorization grant.
     */
    public String revisionScopeSha256() {
        var digest = Sha256Digests.sha256();
        var mode = profile.addressingMode();
        boolean cname = mode == StorageAddressingMode.CNAME;
        // Established unguarded scopes keep their exact identity. CNAME uses v2;
        // a positively declared expected S3 account owner uses v3.
        String expectedOwner = profile.expectedBucketOwner();
        String domain = expectedOwner != null ? "pangrova-object-route-v3"
                : (cname ? "pangrova-object-route-v2" : "pangrova-object-route-v1");
        for (String field : List.of(domain,
                profile.name(), profile.type().name(), profile.bucket(), profile.prefix(), profile.endpoint(),
                profile.region(), baseKey, cname ? mode.literal() : Boolean.toString(mode.pathStyle()),
                profile.options().getOrDefault("sse-type", ""),
                profile.options().getOrDefault("sse-kms-key-id", ""))) {
            updateRouteField(digest, field);
        }
        if (expectedOwner != null) updateRouteField(digest, expectedOwner);
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void updateRouteField(java.security.MessageDigest digest, String field) {
        if (field.length() > MAX_ROUTING_FIELD_LENGTH || !StandardCharsets.UTF_8.newEncoder().canEncode(field)) {
            throw new IllegalArgumentException("Invalid exact storage routing identity");
        }
        byte[] utf8 = field.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(utf8.length).array());
        digest.update(utf8);
    }

    private static String normalizeBase(String base, StorageProfile profile) {
        String value = base == null ? "" : base.trim();
        while (value.startsWith("/")) {
            value = value.substring(1);
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        if (value.isEmpty()) {
            return "";
        }
        if (!profile.isKeyWithinPrefix(value)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "Storage prefix is outside profile '" + profile.name() + "'");
        }
        return value;
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID, message);
    }
}
