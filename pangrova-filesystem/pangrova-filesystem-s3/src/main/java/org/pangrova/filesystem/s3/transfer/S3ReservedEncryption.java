package org.pangrova.filesystem.s3.transfer;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.function.Consumer;
import java.util.regex.Pattern;

/** The original reserved-write request and its separately verified immutable storage policy. */
@Internal
public final class S3ReservedEncryption {
    private static final String S3 = "AES256";
    private static final String KMS = "aws:kms";
    private static final Pattern KMS_KEY_ARN =
            Pattern.compile("arn:[a-z0-9-]+:kms:([a-z0-9-]+):[0-9]{12}:key/[a-zA-Z0-9-]+");

    private final String algorithm;
    private final String key;

    private S3ReservedEncryption(String algorithm, String key) {
        this.algorithm = algorithm;
        this.key = key;
    }

    /** Reads the immutable request settings from the selected storage profile. */
    public static S3ReservedEncryption from(StorageProfile profile) {
        return new S3ReservedEncryption(profile.options().getOrDefault("sse-type", ""),
                profile.options().getOrDefault("sse-kms-key-id", ""));
    }

    /** Checks whether this storage policy can be represented in a reserved object request. */
    public boolean supported() {
        return (algorithm.isEmpty() || S3.equals(algorithm) || KMS.equals(algorithm))
                && (key.isEmpty() || KMS.equals(algorithm));
    }

    /** Managed multipart has an explicit, unambiguous value; the default encryption is not evidence. */
    public static boolean qualifiesManaged(StorageProfile profile) {
        var policy = from(profile);
        if (profile.expectedBucketOwner() == null) return false;
        if (S3.equals(policy.algorithm)) return policy.key.isEmpty();
        // S3 SSE-KMS uses a key in the bucket region; aliases and bare IDs do not prove a canonical key.
        var key = KMS_KEY_ARN.matcher(policy.key);
        return KMS.equals(policy.algorithm) && key.matches() && profile.region().equals(key.group(1));
    }

    /** Writes this policy onto the original reserved request. */
    public void apply(Consumer<String> setAlgorithm, Consumer<String> setKey) {
        if (!algorithm.isEmpty()) setAlgorithm.accept(algorithm);
        if (!key.isEmpty()) setKey.accept(key);
    }

    /** Checks the separately observed policy against the original reserved request. */
    public boolean matches(String actualAlgorithm, String actualKey) {
        return supported() && (algorithm.isEmpty() || algorithm.equals(actualAlgorithm))
                && (key.isEmpty() || key.equals(actualKey));
    }
}
