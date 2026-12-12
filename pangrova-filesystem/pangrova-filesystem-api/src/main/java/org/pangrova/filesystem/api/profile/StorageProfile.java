package org.pangrova.filesystem.api.profile;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;

import java.net.URI;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable configuration for an external storage location.
 * Represents a named set of credentials and endpoint configuration for accessing
 * object storage buckets/containers beyond the catalog's default warehouse path.
 *
 * <p>Analogous to Databricks External Locations / Snowflake External Stages.</p>
 *
 * @param name        unique profile name (used in SQL: {@code STORAGE 'name'})
 * @param type        storage backend type (S3, OSS, GCS, ADLS, LOCAL)
 * @param bucket      bucket or container name
 * @param prefix      optional path prefix within the bucket (restricts accessible scope)
 * @param endpoint    optional custom endpoint URL (for S3-compatible services)
 * @param region      cloud region identifier
 * @param credentials authentication credentials (access-key-id, secret-access-key, role-arn, session-token)
 * @param options     additional configuration (max-connections, sse-type, path-style-access, etc.)
 */
@Experimental
public record StorageProfile(
        String name,
        StorageType type,
        String bucket,
        String prefix,
        String endpoint,
        String region,
        Map<String, String> credentials,
        Map<String, String> options
) {

    private static final int MAX_KEY_REFERENCE_LENGTH = 2048;

    /** Non-secret expected ownership of an S3 bucket, not a credential or a grant. */
    public static final String EXPECTED_BUCKET_OWNER = "expected-bucket-owner";

    /** Opt-in for ordered artifact output only; it never enables a provider or grants write authority. */
    public static final String ARTIFACT_WRITE_MODE = "artifact-write-mode";
    public static final String VERIFIED_MULTIPART = "verified-multipart-v1";
    public static final String SSE_TYPE = "sse-type";
    public static final String SSE_KEY = "sse-kms-key-id";

    public StorageProfile {
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(bucket, "bucket must not be null");
        if (prefix == null) prefix = "";
        if (endpoint == null) endpoint = "";
        if (region == null) region = "";
        credentials = credentials == null ? Map.of() : Map.copyOf(credentials);
        options = options == null ? Map.of() : Map.copyOf(options);
        if (options.containsKey(EXPECTED_BUCKET_OWNER)
                && (type != StorageType.S3 || !options.get(EXPECTED_BUCKET_OWNER).matches("[0-9]{12}"))) {
            throw new IllegalArgumentException("Expected bucket owner requires a canonical S3 account id");
        }
        if (options.containsKey(ARTIFACT_WRITE_MODE)) validateArtifactWriteMode(type, options);
        // An explicitly declared route cannot be ignored by a legacy provider caller.
        if (options.containsKey(StorageAddressingMode.OPTION)) resolveAddressing(type, endpoint, options);
    }

    /** Declaration only: a qualifying output and independent provider checks remain mandatory. */
    public boolean requestsVerifiedMultipart() {
        return VERIFIED_MULTIPART.equals(options.get(ARTIFACT_WRITE_MODE));
    }

    private static void validateArtifactWriteMode(StorageType type, Map<String, String> options) {
        if (!VERIFIED_MULTIPART.equals(options.get(ARTIFACT_WRITE_MODE))) {
            throw new IllegalArgumentException("Unknown artifact write mode");
        }
        String algorithm = options.get(SSE_TYPE);
        String key = options.getOrDefault(SSE_KEY, "");
        // Validate the declaration shape, not SDK qualification, placement or access.
        boolean providerKms = switch (type) {
            case S3 -> "aws:kms".equals(algorithm);
            case OSS -> "KMS".equals(algorithm);
            default -> throw new IllegalArgumentException("Verified multipart requires an object-store profile");
        };
        boolean validEncryption = "AES256".equals(algorithm) ? key.isEmpty() : providerKms && !key.isBlank();
        if ((type == StorageType.S3 && !options.containsKey(EXPECTED_BUCKET_OWNER))
                || !validEncryption
                || key.length() > MAX_KEY_REFERENCE_LENGTH || key.chars().anyMatch(c -> Character.isWhitespace(c)
                || Character.isISOControl(c))) {
            throw new IllegalArgumentException("Verified multipart requires explicit original storage settings");
        }
    }

    /** Returns true only for an unambiguous object URL within this profile's scope. */
    public boolean matchesUrl(String url) {
        if (url == null || type == StorageType.LOCAL) return false;
        try {
            URI uri = StorageLocationUri.parse(url);
            if (!matchesScheme(uri.getScheme()) || !bucket.equals(uri.getRawAuthority())) {
                return false;
            }
            String path = uri.getRawPath();
            return path != null && path.startsWith("/")
                    && isKeyWithinPrefix(path.substring(1));
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    /**
     * Validates that the given key path is within this profile's prefix scope.
     *
     * @param key the object key (path within bucket)
     * @return true if the key is within the allowed prefix
     */
    public boolean isKeyWithinPrefix(String key) {
        if (!safeKey(key)) return false;
        String root = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
        if (!prefix.isEmpty() && !safeKey(root)) return false;
        if (root.isEmpty()) return true;
        return key.startsWith(root + "/")
                || (!prefix.endsWith("/") && key.equals(root));
    }

    /** URI provider identity only; never aliases one cloud backend to another. */
    public boolean matchesScheme(String scheme) {
        if (scheme == null) return false;
        return switch (type) {
            case S3 -> "s3".equalsIgnoreCase(scheme);
            case OSS -> "oss".equalsIgnoreCase(scheme);
            case GCS -> "gs".equalsIgnoreCase(scheme);
            case ADLS -> "abfss".equalsIgnoreCase(scheme);
            case LOCAL -> false;
        };
    }

    private static boolean safeKey(String key) {
        if (key == null || key.isEmpty() || key.startsWith("/")
                || key.indexOf('%') >= 0 || key.indexOf('\\') >= 0
                || key.indexOf('?') >= 0 || key.indexOf('#') >= 0) {
            return false;
        }
        for (String segment : key.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns whether path-style access should be used (required for MinIO).
     */
    public boolean isPathStyleAccess() {
        return "true".equalsIgnoreCase(options.getOrDefault("path-style-access", "false"));
    }

    /** Explicit addressing is optional; historical path/virtual profiles retain their original mode. */
    public StorageAddressingMode addressingMode() {
        return resolveAddressing(type, endpoint, options);
    }

    private static StorageAddressingMode resolveAddressing(StorageType type, String endpoint,
            Map<String, String> options) {
        String explicit = options.get(StorageAddressingMode.OPTION);
        String legacy = options.getOrDefault("path-style-access", "false");
        boolean pathStyle = "true".equalsIgnoreCase(legacy);
        if (explicit != null && !pathStyle && !"false".equalsIgnoreCase(legacy)) {
            throw new IllegalArgumentException("Explicit object addressing requires a boolean path-style flag");
        }
        var mode = StorageAddressingMode.resolve(type, pathStyle, explicit);
        if (mode == StorageAddressingMode.CNAME) mode.requireOrigin(URI.create(endpoint));
        return mode;
    }

    /** Returns the declared expected S3 account owner, or null when no owner is specified. */
    public String expectedBucketOwner() {
        return options.get(EXPECTED_BUCKET_OWNER);
    }

    /**
     * Returns the access key ID from credentials, or null if not configured.
     */
    public String accessKeyId() {
        return credentials.get("access-key-id");
    }

    /**
     * Returns the secret access key from credentials, or null if not configured.
     */
    public String secretAccessKey() {
        return credentials.get("secret-access-key");
    }

    /**
     * Returns the IAM role ARN for AssumeRole authentication, or null if not configured.
     */
    public String roleArn() {
        return credentials.get("role-arn");
    }

    /**
     * Returns the session token for temporary credentials, or null if not configured.
     */
    public String sessionToken() {
        return credentials.get("session-token");
    }

    /**
     * Returns a string representation that redacts sensitive credential values.
     * Never logs access keys or secrets.
     */
    @Override
    public String toString() {
        return "StorageProfile[name=" + name
                + ", type=" + type
                + ", bucket=" + bucket
                + ", prefix=" + prefix
                + ", endpoint=" + endpoint
                + ", region=" + region
                + ", credentials=[REDACTED:" + credentials.size() + " keys]"
                + ", options=" + options + "]";
    }
}
