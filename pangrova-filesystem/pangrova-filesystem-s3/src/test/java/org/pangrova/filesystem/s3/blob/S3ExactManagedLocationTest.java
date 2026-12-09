package org.pangrova.filesystem.s3.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

/** Pure installed factory routing and actual SDK client capability checks; no remote request. */
class S3ExactManagedLocationTest {
    private static final String OWNER = "123456789012";
    private static final String PREFIX = "managed/files";
    private static final String REGION = "us-east-1";

    @Test
    void installedProviderProjectsTheSameCredentialFreeOwnerBoundRootForControlAndExecution() {
        var settings = configuration();
        var installed = ServiceLoader.load(BlobStorageFactory.class);
        var control = BlobStorageFactory.requireExactManagedLocation(settings, installed);
        var execution = BlobStorageFactory.requireExactManagedLocation(settings, List.of(new S3BlobStorageFactory()));
        assertThat(control).isEqualTo(execution);
        assertThat(control.profile().name()).isEqualTo(BlobStorageFactory.EXACT_MANAGED_SCOPE);
        assertThat(control.profile().type()).isEqualTo(StorageType.S3);
        assertThat(control.profile().expectedBucketOwner()).isEqualTo(OWNER);
        assertThat(control.profile().options()).containsEntry("sse-type", "AES256");
        assertThat(control.profile().addressingMode()).isEqualTo(StorageAddressingMode.VIRTUAL_HOSTED);
        assertThat(control.baseKey()).isEqualTo(PREFIX);
        assertThat(control.profile().credentials()).isEmpty();
        assertThat(control.profile().endpoint()).isEmpty();
        assertThat(S3ClientRoutes.isStandardAwsRoute(control.profile())).isTrue();
        var expected = new ObjectLocation(new StorageProfile(BlobStorageFactory.EXACT_MANAGED_SCOPE,
                StorageType.S3, "managed-files", PREFIX, "", REGION, Map.of(),
                Map.of("path-style-access", "false", "sse-type", "AES256",
                        StorageProfile.EXPECTED_BUCKET_OWNER, OWNER)), PREFIX);
        assertThat(control.revisionScopeSha256()).isEqualTo(expected.revisionScopeSha256());
        try (var provider = new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create())) {
            var accessor = provider.accessor(control.profile());
            assertThat(accessor.supportsReservedPut(control)).isTrue();
            assertThat(accessor.supportsReservedMultipart(control)).isTrue();
            assertThat(accessor.requireReservedMultipartTarget(control, "publication/test", 9 * 1024 * 1024))
                    .isEqualTo(control.exactTarget("publication/test", 9 * 1024 * 1024));
        }
    }

    @Test
    void explicitStandardCanonicalEndpointAndRegionalKmsKeyBecomeLiteralRouteIdentity() {
        var settings = configuration();
        settings.put("file.storage.s3.endpoint", "https://s3.us-east-1.amazonaws.com:443/");
        settings.put("file.storage.s3.path-style-access", "true");
        settings.put("file.storage.s3.sse", "aws:kms");
        String key = "arn:aws:kms:us-east-1:999999999999:key/example-key";
        settings.put("file.storage.s3.kms-key-id", key);
        var root = new S3BlobStorageFactory().exactManagedLocation(settings).orElseThrow();
        assertThat(root.profile().endpoint()).isEqualTo("https://s3.us-east-1.amazonaws.com");
        assertThat(root.profile().addressingMode()).isEqualTo(StorageAddressingMode.PATH_STYLE);
        assertThat(root.profile().options()).containsEntry("sse-type", "aws:kms")
                .containsEntry("sse-kms-key-id", key);
        assertThat(root.profile().expectedBucketOwner()).isEqualTo(OWNER);
        assertThat(root.profile().credentials()).isEmpty();
        try (var provider = new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create())) {
            var accessor = provider.accessor(root.profile());
            assertThat(accessor.supportsReservedMultipart(root)).isTrue();
        }
    }

    @Test
    void onlyQualifiedStandardRoutesAndExplicitManagedPolicyAreProjected() {
        var factory = new S3BlobStorageFactory();
        var noOwner = configuration();
        noOwner.remove("file.storage.s3.expected-bucket-owner");
        assertThat(factory.exactManagedLocation(noOwner)).isEmpty();

        var noPrefix = configuration();
        noPrefix.put("file.storage.s3.prefix", "");
        assertThat(factory.exactManagedLocation(noPrefix)).isEmpty();

        var custom = configuration();
        custom.put("file.storage.s3.endpoint", "https://compatible.example");
        assertThat(factory.exactManagedLocation(custom)).isEmpty();

        var kms = configuration();
        kms.put("file.storage.s3.sse", "aws:kms");
        for (String key : List.of("bare-key-id", "arn:aws:kms:us-east-1:123456789012:alias/configured",
                "arn:aws:kms:us-west-2:123456789012:key/other-region")) {
            kms.put("file.storage.s3.kms-key-id", key);
            assertThat(factory.exactManagedLocation(kms)).isEmpty();
        }
    }

    private static Map<String, String> configuration() {
        return new HashMap<>(Map.of("file.storage-backend", "s3", "file.storage.s3.bucket", "managed-files",
                "file.storage.s3.region", REGION, "file.storage.s3.prefix", PREFIX,
                "file.storage.s3.expected-bucket-owner", OWNER, "file.storage.s3.sse", "AES256"));
    }
}
