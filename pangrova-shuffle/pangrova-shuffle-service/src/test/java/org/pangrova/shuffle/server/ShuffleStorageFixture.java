package org.pangrova.shuffle.server;

import java.util.Map;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3VersionedObjectNamespace;
import software.amazon.awssdk.services.s3.S3Client;

/** Fault injection against the real SDK adapter, not an in-memory shuffle transport. */
final class ShuffleStorageFixture {
    private ShuffleStorageFixture() {}

    static FilesystemShuffleStorage open(S3Client client, String bucket, String prefix) {
        var config = client.serviceClientConfiguration();
        var profile = new StorageProfile("shuffle-test", StorageType.S3, bucket, prefix,
                config.endpointOverride().map(Object::toString).orElse(""), config.region().id(),
                Map.of(), Map.of("path-style-access", "true"));
        return new FilesystemShuffleStorage(S3VersionedObjectNamespace.takeOwnership(client,
                new ObjectLocation(profile, prefix)), () -> {});
    }
}
