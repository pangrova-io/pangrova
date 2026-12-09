package org.pangrova.testing.integration.catalog;

import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.nio.file.Path;

/** Actual dedicated SDK provider owners in a JUnit-isolated fixture trust context. */
final class S3SdkWireFixture {
    private S3SdkWireFixture() {}

    @FunctionalInterface interface Exercise {
        void run(Session fixture) throws Exception;
    }

    static void exercise(Path directory, String bucket, Exercise exercise) throws Exception {
        try (var wire = new S3VersionedMultipartFixture(directory, bucket, "123456789012");
                var ignored = wire.trustInIsolatedJvm()) {
            exercise.run(new Session(wire));
        }
    }

    record Session(S3VersionedMultipartFixture wire) {
        ObjectStoreAccessorProvider provider() {
            return new S3ObjectStoreAccessorProvider(
                    StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
        }
    }
}
