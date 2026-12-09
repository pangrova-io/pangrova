package org.pangrova.filesystem.s3.blob;

import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.blob.BlobStorage;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedBlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;
import org.pangrova.filesystem.s3.transfer.S3ReservedEncryption;

import java.util.Map;
import java.util.Optional;

public final class S3BlobStorageFactory implements ManagedBlobStorageFactory {
    @Override
    public String providerId() {
        return "s3";
    }

    @Override
    public int apiVersion() {
        return API_VERSION;
    }

    /** Projects only an explicitly owner-scoped standard AWS route, without opening a provider client. */
    @Override
    public Optional<ObjectLocation> exactManagedLocation(Map<String, String> configuration) {
        var settings = S3BlobStorageSettingsParser.parse(configuration);
        if (settings.expectedBucketOwner().isEmpty() || settings.prefix().isEmpty()) return Optional.empty();
        var mode = StorageAddressingMode.legacy(settings.pathStyleAccess());
        var options = Map.of(StorageAddressingMode.OPTION, mode.literal(),
                "path-style-access", Boolean.toString(settings.pathStyleAccess()),
                "sse-type", settings.encryption().mode().toString(),
                "sse-kms-key-id", settings.encryption().kmsKeyId(),
                StorageProfile.EXPECTED_BUCKET_OWNER, settings.expectedBucketOwner());
        String endpoint = settings.endpoint() == null ? "" : settings.endpoint().toASCIIString();
        var profile = new StorageProfile(EXACT_MANAGED_SCOPE, StorageType.S3, settings.bucket(),
                settings.prefix(), endpoint, settings.region(), Map.of(), options);
        if (!S3ClientRoutes.isStandardAwsRoute(profile) || !S3ReservedEncryption.qualifiesManaged(profile)) {
            return Optional.empty();
        }
        return Optional.of(new ObjectLocation(profile, settings.prefix()));
    }

    @Override
    public BlobStorage create(Map<String, String> configuration) {
        return new S3BlobStorage(S3BlobStorageSettingsParser.parse(configuration));
    }

    @Override
    public ManagedBlobStorage createForCopy(Map<String, String> configuration) {
        var settings = S3BlobStorageSettingsParser.parse(configuration);
        if (settings.endpoint() == null) {
            throw new IllegalArgumentException("Managed COPY staging requires file.storage.s3.endpoint");
        }
        return S3BlobStorage.forCopyStaging(settings);
    }
}
