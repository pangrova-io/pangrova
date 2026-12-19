package org.pangrova.filesystem.oss.client;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.regex.Pattern;

import org.pangrova.common.enums.StorageAddressingMode;

/** Validated OSS routing, encryption and transfer settings. Each operation retains its own version policy. */
public record OssStorageSettings(String bucket, String region, URI endpoint, String prefix, Encryption encryption,
                       StorageAddressingMode addressingMode, Duration connectTimeout, Duration readTimeout) {
    private static final Pattern BUCKET = Pattern.compile("(?=.{3,63}$)[a-z0-9][a-z0-9-]*[a-z0-9]");
    private static final Pattern REGION = Pattern.compile("[a-z0-9][a-z0-9-]{0,62}");
    private static final Pattern PREFIX = Pattern.compile("[A-Za-z0-9!_.*'()/=-]*");
    private static final int OBJECT_KEY_SUFFIX_LENGTH = 135;
    private static final int MAX_OBJECT_KEY_LENGTH = 1023;
    private static final int MAX_PORT = 65535;

    public OssStorageSettings {
        requireMatch("bucket", bucket, BUCKET);
        requireMatch("region", region, REGION);
        requireOrigin(endpoint);
        requirePrefix(prefix);
        Objects.requireNonNull(encryption, "encryption");
        Objects.requireNonNull(addressingMode, "addressingMode").requireOrigin(endpoint);
        requireTimeout(connectTimeout);
        requireTimeout(readTimeout);
    }

    /** Historical settings constructor retains the exact path/virtual interpretation. */
    public OssStorageSettings(String bucket, String region, URI endpoint, String prefix, Encryption encryption,
            boolean pathStyleAccess, Duration connectTimeout, Duration readTimeout) {
        this(bucket, region, endpoint, prefix, encryption, StorageAddressingMode.legacy(pathStyleAccess),
                connectTimeout, readTimeout);
    }

    public boolean pathStyleAccess() { return addressingMode.pathStyle(); }

    private static void requireMatch(String name, String value, Pattern pattern) {
        if (value == null || !pattern.matcher(value).matches()) {
            throw new IllegalArgumentException("Invalid OSS " + name);
        }
    }

    private static void requireOrigin(URI endpoint) {
        if (endpoint == null || !"https".equalsIgnoreCase(endpoint.getScheme()) || endpoint.getHost() == null
                || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null
                || (endpoint.getRawPath() != null && !endpoint.getRawPath().isEmpty())
                || endpoint.getPort() == 0 || endpoint.getPort() > MAX_PORT) {
            throw new IllegalArgumentException("OSS endpoint must be an HTTPS origin without path or credentials");
        }
    }

    private static void requirePrefix(String prefix) {
        if (prefix == null || !PREFIX.matcher(prefix).matches()
                || prefix.length() + OBJECT_KEY_SUFFIX_LENGTH > MAX_OBJECT_KEY_LENGTH
                || prefix.startsWith("/") || prefix.endsWith("/") || prefix.contains("//")) {
            throw new IllegalArgumentException("Invalid OSS object prefix");
        }
        for (String segment : prefix.split("/")) {
            if (".".equals(segment) || "..".equals(segment)) {
                throw new IllegalArgumentException("Invalid OSS prefix segment");
            }
        }
    }

    private static void requireTimeout(Duration value) {
        if (value == null || value.isNegative() || value.isZero() || value.toMillis() < 1
                || value.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid OSS socket timeout");
        }
    }

    /** Required immutable server-side encryption policy; KMS uses an exact key id. */
    public record Encryption(String algorithm, String kmsKeyId) {
        public Encryption {
            if (!"AES256".equals(algorithm) && !"KMS".equals(algorithm)) {
                throw new IllegalArgumentException("OSS encryption must be AES256 or KMS");
            }
            kmsKeyId = kmsKeyId == null ? "" : kmsKeyId.trim();
            if (("KMS".equals(algorithm) && kmsKeyId.isEmpty())
                    || ("AES256".equals(algorithm) && !kmsKeyId.isEmpty())) {
                throw new IllegalArgumentException("OSS KMS requires a key id; AES256 must not specify one");
            }
        }
    }
}
