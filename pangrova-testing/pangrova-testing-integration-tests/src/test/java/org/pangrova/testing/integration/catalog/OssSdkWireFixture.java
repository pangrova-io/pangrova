package org.pangrova.testing.integration.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.nio.file.Path;
import java.util.function.ToLongFunction;

/** Owns the real official provider factory for one isolated test TLS endpoint. */
final class OssSdkWireFixture {
    private OssSdkWireFixture() {}

    @FunctionalInterface interface Exercise {
        void run(Session fixture) throws Exception;
    }

    static void exercise(Path directory, String identity, Exercise exercise) throws Exception {
        exercise(directory, identity, false, exercise);
    }

    private static void exercise(Path directory, String identity, boolean discovery, Exercise exercise)
            throws Exception {
        ToLongFunction<byte[]> checksum = bytes -> {
            var crc = new CRC64();
            crc.update(bytes, 0, bytes.length);
            return crc.getValue();
        };
        try (var ca = new TestTlsAuthority(directory)) {
            var tls = TestHttpsEndpoint.serverContext(ca.root(), ca.issue(identity, "localhost", false));
            try (var wire = discovery ? OssVersionedObjectFixture.metadataDiscovery(tls, checksum)
                    : new OssVersionedObjectFixture(tls, checksum)) {
                exercise.run(new Session(wire, TestHttpsEndpoint.trustContext(ca.root()), ca.root()));
            }
        }
    }

    /** Actual SDK discovery path in a JUnit-isolated default trust context, restored on close. */
    static void exerciseDefaultTrust(Path directory, String identity, Exercise exercise) throws Exception {
        exerciseDefaultTrust(directory, identity, false, exercise);
    }

    static void exerciseMetadataDiscoveryDefaultTrust(Path directory, String identity, Exercise exercise)
            throws Exception {
        exerciseDefaultTrust(directory, identity, true, exercise);
    }

    private static void exerciseDefaultTrust(Path directory, String identity, boolean discovery, Exercise exercise)
            throws Exception {
        exercise(directory, identity, discovery, fixture -> {
            Path trust = directory.resolve("oss-wire-trust.jks");
            TestHttpsEndpoint.writeTrustStore(trust, fixture.root(), "test-fixture".toCharArray());
            var keys = java.util.List.of("javax.net.ssl.trustStore", "javax.net.ssl.trustStorePassword",
                    "javax.net.ssl.trustStoreType");
            var originals = keys.stream().map(System::getProperty).toArray(String[]::new);
            SSLContext originalContext = SSLContext.getDefault();
            try {
                System.setProperty(keys.get(0), trust.toString());
                System.setProperty(keys.get(1), "test-fixture");
                System.setProperty(keys.get(2), "JKS");
                SSLContext.setDefault(fixture.tls());
                exercise.run(fixture);
            } finally {
                SSLContext.setDefault(originalContext);
                for (int index = 0; index < keys.size(); index++) {
                    if (originals[index] == null) System.clearProperty(keys.get(index));
                    else System.setProperty(keys.get(index), originals[index]);
                }
            }
        });
    }

    record Session(OssVersionedObjectFixture wire, SSLContext tls, Path root) {
        ObjectStoreAccessorProvider provider() {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"), tls);
        }
    }
}
