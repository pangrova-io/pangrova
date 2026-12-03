package org.pangrova.filesystem.s3.object;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.retry.RetryPolicyContext;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import static org.assertj.core.api.Assertions.assertThat;

class S3NamespaceRetryTest {
    @Test
    void retriesSafeReadsButSurfacesUnconfirmedPutToTheReservationOwner() {
        var unavailable = RetryPolicyContext.builder().httpStatusCode(503).retriesAttempted(0)
                .exception(S3Exception.builder().statusCode(503).build());
        var condition = S3VersionedObjectNamespace.requestSafeRetries().retryCondition();

        assertThat(condition.shouldRetry(unavailable.originalRequest(GetObjectRequest.builder().build()).build()))
                .isTrue();
        assertThat(condition.shouldRetry(unavailable.originalRequest(PutObjectRequest.builder().build()).build()))
                .isFalse();
    }
    @Test
    void implicitNamespaceCannotBeRedirectedBySdkEnvironmentOrProfileSettings() {
        var profile = new org.pangrova.filesystem.api.profile.StorageProfile("shuffle",
                org.pangrova.common.enums.StorageType.S3, "bucket", "tree", "", "us-east-1",
                java.util.Map.of(), java.util.Map.of());
        var location = new org.pangrova.filesystem.api.object.ObjectLocation(profile, "tree");
        // Equivalent effective SDK route to AWS_ENDPOINT_URL_S3, without mutating process-global properties.
        try (var client = software.amazon.awssdk.services.s3.S3Client.builder()
                .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                .credentialsProvider(software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider.create())
                .endpointOverride(java.net.URI.create("http://route-for-oracle.invalid")).build()) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> S3VersionedObjectNamespace.takeOwnership(client, location))
                    .isInstanceOf(org.pangrova.common.exception.PangrovaException.class).hasMessageContaining("route");
        }
    }
}
