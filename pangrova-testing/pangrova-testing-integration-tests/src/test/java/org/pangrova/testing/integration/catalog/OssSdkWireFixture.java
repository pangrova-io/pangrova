package org.pangrova.testing.integration.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.blob.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.nio.file.Path;

/** Owns the real official provider factory for one isolated test TLS endpoint. */
final class OssSdkWireFixture {
    private OssSdkWireFixture() {}

    @FunctionalInterface interface Exercise {
        void run(Session fixture) throws Exception;
    }

    static void exercise(Path directory, String identity, Exercise exercise) throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue(identity, "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            exercise.run(new Session(wire, TestHttpsEndpoint.trustContext(ca.root()), ca.root()));
        }
    }

    record Session(OssVersionedObjectFixture wire, SSLContext tls, Path root) {
        ObjectStoreAccessorProvider provider() {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"), tls);
        }
    }
}
