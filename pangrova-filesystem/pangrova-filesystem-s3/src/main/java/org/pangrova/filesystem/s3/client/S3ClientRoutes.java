package org.pangrova.filesystem.s3.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.profile.StorageProfile;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;
import software.amazon.awssdk.services.s3.S3Utilities;

import java.net.URI;
import java.util.Optional;

/** Shared SDK endpoint, region and addressing policy; does not own credentials, caching or retry policy. */
@Internal
public final class S3ClientRoutes {
    private static final String DEFAULT_REGION = "us-east-1";
    private static final String ROUTE_PROBE_KEY = "__pangrova_route_probe__";

    private S3ClientRoutes() {}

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

    /** SDK service configuration shared by the client and presigner for the same profile. */
    public static S3Configuration configuration(boolean pathStyle) {
        return S3Configuration.builder().pathStyleAccessEnabled(pathStyle).build();
    }

    /** Opens an owned async SDK client only when its effective route matches the declared one. */
    public static S3AsyncClient openAsync(String bucket, String region, URI endpoint, boolean pathStyle,
            AwsCredentialsProvider credentials) {
        var client = asyncBuilder(region, endpoint, pathStyle, credentials).build();
        try {
            requireRoute(client.serviceClientConfiguration(), client.utilities(), bucket, region, endpoint, pathStyle);
            return client;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, client);
            throw failure;
        }
    }

    private static PangrovaException unavailable(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message);
    }
}
