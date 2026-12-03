package org.pangrova.testing.integration.catalog;

import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.nio.file.Path;
import java.util.List;

/** Actual dedicated SDK provider owners in a JUnit-isolated fixture trust context. */
public final class S3SdkWireFixture {
    private S3SdkWireFixture() {}

    @FunctionalInterface public interface Exercise {
        void run(Session fixture) throws Exception;
    }

    public static void exercise(Path directory, String bucket, Exercise exercise) throws Exception {
        try (var wire = new S3VersionedMultipartFixture(directory, bucket, "123456789012")) {
            Path trust = directory.resolve("s3-wire-trust.jks");
            wire.writeTrustStore(trust, "test-fixture".toCharArray());
            var properties = List.of("javax.net.ssl.trustStore", "javax.net.ssl.trustStorePassword",
                    "javax.net.ssl.trustStoreType");
            var originals = properties.stream().map(System::getProperty).toArray(String[]::new);
            try {
                System.setProperty(properties.get(0), trust.toString());
                System.setProperty(properties.get(1), "test-fixture");
                System.setProperty(properties.get(2), "JKS");
                exercise.run(new Session(wire));
            } finally {
                for (int i = 0; i < properties.size(); i++) {
                    if (originals[i] == null) System.clearProperty(properties.get(i));
                    else System.setProperty(properties.get(i), originals[i]);
                }
            }
        }
    }

    public record Session(S3VersionedMultipartFixture wire) {
        ObjectStoreAccessorProvider provider() {
            return new S3ObjectStoreAccessorProvider(
                    StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
        }
    }
}
