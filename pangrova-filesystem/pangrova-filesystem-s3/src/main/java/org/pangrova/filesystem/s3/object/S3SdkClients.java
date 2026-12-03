package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;
import software.amazon.awssdk.services.s3.S3Utilities;

import java.io.Serializable;
import java.net.URI;
import java.util.Set;
import java.util.Optional;

/** S3 transport configuration only; callers retain their operation-specific retry and client ownership. */
public final class S3SdkClients {
    private static final int MAX_PORT = 65535;
    private static final String DEFAULT_REGION = "us-east-1";
    private static final String ROUTE_PROBE_KEY = "__pangrova_route_probe__";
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

    /** Opens an owned SDK client only when the SDK's effective routing matches the declared profile. */
    public static S3Client openSync(S3ClientBuilder builder, StorageProfile profile) {
        if (profile.type() != StorageType.S3) throw unavailable("Expected an S3 storage profile");
        return openSync(builder, profile.bucket(), region(profile), endpoint(profile), profile.isPathStyleAccess());
    }

    /** Opens an owned SDK client for an explicitly configured backend, preserving caller retry policy. */
    public static S3Client openSync(S3ClientBuilder builder, String bucket, String region, URI endpoint,
            boolean pathStyle) {
        S3Client client = builder.build();
        try {
            requireRoute(client.serviceClientConfiguration(), client.utilities(), bucket, region, endpoint, pathStyle);
            return client;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, client);
            throw failure;
        }
    }

    /** Checks a borrowed client without closing it or issuing any storage request. */
    public static void requireRoute(S3Client client, StorageProfile profile) {
        if (profile.type() != StorageType.S3) throw unavailable("Expected an S3 storage profile");
        requireRoute(client.serviceClientConfiguration(), client.utilities(), profile.bucket(),
                region(profile), endpoint(profile), profile.isPathStyleAccess());
    }

    /** Standard AWS route used by the existing exact provider capability checks; no custom endpoint inference. */
    public static boolean isStandardAwsRoute(StorageProfile profile) {
        if (profile.type() != StorageType.S3) return false;
        String endpoint = profile.endpoint();
        String region = region(profile);
        return endpoint.isEmpty() || endpoint.equals("https://s3." + region + ".amazonaws.com")
                || (region.equals(DEFAULT_REGION) && endpoint.equals("https://s3.amazonaws.com"));
    }

    private static String region(StorageProfile profile) {
        return profile.region().isEmpty() ? DEFAULT_REGION : profile.region();
    }

    private static URI endpoint(StorageProfile profile) {
        return profile.endpoint().isEmpty() ? null : URI.create(profile.endpoint());
    }

    private static void requireRoute(S3ServiceClientConfiguration actual, S3Utilities actualUtilities,
            String bucket, String region, URI endpoint, boolean pathStyle) {
        // SDK endpoint overrides can be inherited from environment or shared AWS profiles.
        // An implicit override must never masquerade as the configured default AWS route.
        if (!region.equals(actual.region().id()) || !Optional.ofNullable(endpoint).equals(actual.endpointOverride())) {
            throw unavailable("Effective S3 client endpoint or region differs from the declared storage route");
        }
        var declared = S3Utilities.builder().region(Region.of(region)).s3Configuration(configuration(pathStyle))
                .dualstackEnabled(false).fipsEnabled(false);
        if (endpoint != null) declared.endpoint(endpoint);
        var expectedUrl = declared.build().getUrl(request -> request.bucket(bucket).key(ROUTE_PROBE_KEY));
        var actualUrl = actualUtilities.getUrl(request -> request.bucket(bucket).key(ROUTE_PROBE_KEY));
        if (!URI.create(expectedUrl.toExternalForm()).equals(URI.create(actualUrl.toExternalForm()))) {
            throw unavailable("Effective S3 bucket addressing differs from the declared storage route");
        }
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
            var builder = syncBuilder(region, URI.create(endpoint), pathStyle,
                    credentials(accessKey, secretKey, token));
            // Iceberg uses multi-object deletes. Compatible endpoints can require
            // Content-MD5 on that request even when the SDK supplies a CRC.
            builder.addPlugin(LegacyMd5Plugin.create());
            return openSync(builder, bucket, region, URI.create(endpoint), pathStyle);
        }

        /** Fresh async client owned by the streaming format implementation. */
        public S3AsyncClient async() {
            URI origin = URI.create(endpoint);
            var client = asyncBuilder(region, origin, pathStyle, credentials(accessKey, secretKey, token)).build();
            try {
                requireRoute(client.serviceClientConfiguration(), client.utilities(),
                        bucket, region, origin, pathStyle);
                return client;
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, client);
                throw failure;
            }
        }

        @Override public String toString() { return "ExplicitS3Client[REDACTED]"; }
    }

    private static PangrovaException unavailable(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
