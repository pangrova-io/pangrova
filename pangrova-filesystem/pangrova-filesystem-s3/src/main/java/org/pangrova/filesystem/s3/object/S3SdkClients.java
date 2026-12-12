package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.Serializable;
import java.net.URI;
import java.util.Set;

/** Explicit serializable supplier for independently owned format SDKs; it is not the shared route owner. */
public final class S3SdkClients {
    private static final int MAX_PORT = 65535;
    private static final Set<String> EXPLICIT_KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    private S3SdkClients() {}

    static AwsCredentialsProvider explicitCredentials(StorageProfile profile) {
        requireExplicit(profile);
        return credentials(profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken());
    }

    private static void requireExplicit(StorageProfile profile) {
        if (profile.type() != StorageType.S3 || !EXPLICIT_KEYS.containsAll(profile.credentials().keySet())) {
            throw unavailable("Unsupported explicit S3 credentials");
        }
        if (blank(profile.accessKeyId()) || blank(profile.secretAccessKey())) {
            throw unavailable("Incomplete explicit S3 credentials");
        }
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    private static AwsCredentialsProvider credentials(String accessKey, String secretKey, String token) {
        return StaticCredentialsProvider.create(blank(token) ? AwsBasicCredentials.create(accessKey, secretKey)
                : AwsSessionCredentials.create(accessKey, secretKey, token));
    }

    /** A closed catalog authority; no implicit credential chain and no cached-client ownership transfer. */
    public static Explicit explicit(StorageProfile profile) {
        requireExplicit(profile);
        if (profile.expectedBucketOwner() != null) {
            throw unavailable("The explicit streaming SDK does not support its required bucket owner guard");
        }
        if (blank(profile.endpoint()) || blank(profile.region())) {
            throw unavailable("Explicit S3 client routing requires endpoint and region");
        }
        URI endpoint = URI.create(profile.endpoint());
        if (endpoint.getHost() == null || !Set.of("https", "http").contains(endpoint.getScheme())
                || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || endpoint.getPort() == 0 || endpoint.getPort() > MAX_PORT
                || !Set.of("", "/").contains(endpoint.getRawPath())) {
            throw unavailable("Explicit S3 client endpoint must be an origin");
        }
        return new Explicit(profile.bucket(), profile.endpoint(), profile.region(), profile.isPathStyleAccess(),
                profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken());
    }

    /** Serializable supplier state for one explicitly authorized official SDK client. */
    public static final class Explicit implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String bucket;
        private final String endpoint;
        private final String region;
        private final boolean pathStyle;
        private final String accessKey;
        private final String secretKey;
        private final String token;

        private Explicit(String bucket, String endpoint, String region, boolean pathStyle,
                String accessKey, String secretKey, String token) {
            this.bucket = bucket;
            this.endpoint = endpoint;
            this.region = region;
            this.pathStyle = pathStyle;
            this.accessKey = accessKey;
            this.secretKey = secretKey;
            this.token = token;
        }

        /** Fresh client owned by the official streaming FileIO; no cached accessor sharing. */
        public S3Client sync() {
            var builder = S3ClientRoutes.syncBuilder(region, URI.create(endpoint), pathStyle,
                    credentials(accessKey, secretKey, token));
            // Iceberg uses multi-object deletes. Compatible endpoints can require
            // Content-MD5 on that request even when the SDK supplies a CRC.
            builder.addPlugin(LegacyMd5Plugin.create());
            return S3ClientRoutes.openSync(builder, bucket, region, URI.create(endpoint), pathStyle);
        }

        /** Fresh async client owned by the streaming format implementation. */
        public S3AsyncClient async() {
            return S3ClientRoutes.openAsync(bucket, region, URI.create(endpoint), pathStyle,
                    credentials(accessKey, secretKey, token));
        }

        @Override public String toString() { return "ExplicitS3Client[REDACTED]"; }
    }

    private static PangrovaException unavailable(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
