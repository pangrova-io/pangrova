package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.io.Serializable;
import java.net.URI;
import java.util.Set;

/** S3 transport configuration only; callers retain their operation-specific retry and client ownership. */
public final class S3SdkClients {
    private static final int MAX_PORT = 65535;
    private static final Set<String> EXPLICIT_KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    private S3SdkClients() {}

    /** Configures a fresh sync builder; call-specific time budgets and retry policy belong to its owner. */
    public static S3ClientBuilder syncBuilder(String region, URI endpoint, boolean pathStyle,
            AwsCredentialsProvider credentials) {
        var builder = S3Client.builder().region(Region.of(region)).credentialsProvider(credentials)
                .serviceConfiguration(configuration(pathStyle));
        if (endpoint != null) builder.endpointOverride(endpoint);
        return builder;
    }

    private static S3AsyncClientBuilder asyncBuilder(String region, URI endpoint, boolean pathStyle,
            AwsCredentialsProvider credentials) {
        var builder = S3AsyncClient.builder().region(Region.of(region)).credentialsProvider(credentials)
                .serviceConfiguration(configuration(pathStyle));
        if (endpoint != null) builder.endpointOverride(endpoint);
        return builder;
    }

    static S3Configuration configuration(boolean pathStyle) {
        return S3Configuration.builder().pathStyleAccessEnabled(pathStyle).build();
    }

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
        return new Explicit(profile.endpoint(), profile.region(), profile.isPathStyleAccess(),
                profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken());
    }

    /** Serializable supplier state for one explicitly authorized official SDK client. */
    public static final class Explicit implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String endpoint;
        private final String region;
        private final boolean pathStyle;
        private final String accessKey;
        private final String secretKey;
        private final String token;

        private Explicit(String endpoint, String region, boolean pathStyle,
                String accessKey, String secretKey, String token) {
            this.endpoint = endpoint;
            this.region = region;
            this.pathStyle = pathStyle;
            this.accessKey = accessKey;
            this.secretKey = secretKey;
            this.token = token;
        }

        /** Fresh client owned by the official streaming FileIO; no cached accessor sharing. */
        public S3Client sync() {
            var builder = syncBuilder(region, URI.create(endpoint), pathStyle,
                    credentials(accessKey, secretKey, token));
            return builder.build();
        }

        /** Fresh async client owned by the streaming format implementation. */
        public S3AsyncClient async() {
            return asyncBuilder(region, URI.create(endpoint), pathStyle, credentials(accessKey, secretKey, token))
                    .build();
        }

        @Override public String toString() { return "ExplicitS3Client[REDACTED]"; }
    }

    private static PangrovaException unavailable(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
