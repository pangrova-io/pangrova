package org.pangrova.filesystem.oss.blob;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.filesystem.api.blob.BlobStorage;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.Map;
import java.util.Optional;

public final class OssBlobStorageFactory implements BlobStorageFactory {
    @Override
    public String providerId() {
        return "oss";
    }

    @Override
    public int apiVersion() {
        return API_VERSION;
    }

    /** Reuses validated OSS route settings, without opening the never-versioned BlobStorage client. */
    @Override
    public Optional<ObjectLocation> exactManagedLocation(Map<String, String> configuration) {
        var settings = OssBlobStorageSettingsParser.parse(configuration);
        var options = Map.of(StorageAddressingMode.OPTION, settings.addressingMode().literal(),
                "path-style-access", Boolean.toString(settings.pathStyleAccess()),
                "sse-type", settings.encryption().algorithm(), "sse-kms-key-id", settings.encryption().kmsKeyId());
        var profile = new StorageProfile(EXACT_MANAGED_SCOPE, StorageType.OSS, settings.bucket(),
                settings.prefix(), settings.endpoint().toASCIIString(), settings.region(), Map.of(), options);
        return Optional.of(new ObjectLocation(profile, settings.prefix()));
    }

    @Override
    public BlobStorage create(Map<String, String> configuration) {
        return new OssBlobStorage(OssBlobStorageSettingsParser.parse(configuration));
    }
}
