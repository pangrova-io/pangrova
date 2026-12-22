package org.pangrova.filesystem.oss.http;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.blob.OssV1SdkClients;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** A real custom DNS origin, resolved only in a dedicated JVM with an ephemeral hosts file. */
class OssCnameRouteHttpTest {
    private static final String HOST = "oss-fixture.example.test";

    @TempDir Path directory;

    @Test
    void exactCnameWithoutBucketPathOrVersionSubstitution() throws Exception {
        Path hosts = directory.resolve("hosts");
        Files.writeString(hosts, "127.0.0.1 localhost " + HOST + "\n");
        Path output = directory.resolve("child.log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        // Surefire may expose its actual test classpath separately from the booter jar.
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var process = new ProcessBuilder(java, "-Xmx96m", "-Djdk.net.hosts.file=" + hosts,
                "-cp", cp, OssCnameRouteHttpTest.class.getName(), directory.toString())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertThat(process.waitFor(45, TimeUnit.SECONDS))
                    .as("isolated CNAME protocol owner exits within its deadline").isTrue();
            assertThat(process.exitValue()).as("CNAME child result: %s", Files.readString(output)).isZero();
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    /** The child uses the actual provider modules; never changes system DNS or disables TLS verification. */
    public static void main(String[] args) throws Exception {
        try (var http = new OssHttpFixture(Path.of(args[0]), HOST)) {
            // Only this forked JVM trusts the fixture CA; use the production v1 client's public entry point.
            Path roots = Path.of(args[0], "test-oss-trust.jks");
            try (var out = Files.newOutputStream(roots)) {
                http.trustedRoots().store(out, new char[0]);
            }
            System.setProperty("javax.net.ssl.trustStore", roots.toString());
            System.setProperty("javax.net.ssl.trustStoreType", "JKS");
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    http.endpoint.toString(), "cn-hangzhou",
                    Map.of("access-key-id", "test-id", "secret-access-key", "test-secret"),
                    Map.of("path-style-access", "false", "addressing-mode", "cname"));
            var location = new ObjectLocation(profile, "files");
            try (var provider = new OssObjectStoreAccessorProvider(
                    new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
                var accessor = provider.accessor(profile);
                http.putVersion = "cname-original";
                var original = accessor.putReservedRevision(location, "object",
                        new ByteArrayInputStream(new byte[]{1}), 1, null);
                assertThat(http.lastPut.key()).isEqualTo("/files/object");
                assertThat(http.lastPut.authorization()).startsWith("OSS4-HMAC-SHA256");
                http.putVersion = "cname-replacement";
                accessor.putReservedRevision(location, "object", new ByteArrayInputStream(new byte[]{2}), 1, null);
                try (var input = accessor.openRevisionRange(location, original, 0, 1)) {
                    assertThat(input.readAllBytes()).containsExactly(1);
                }
                var compatibility = OssV1SdkClients.explicit(profile).open();
                try {
                    var metadata = compatibility.getObjectMetadata(
                            new com.aliyun.oss.model.GenericRequest("test-bucket", "files/object", "cname-original"));
                    assertThat(metadata.getContentLength()).isEqualTo(1);
                    assertThat(metadata.getVersionId()).isEqualTo("cname-original");
                    assertThat(http.lastHeadVersion).isEqualTo("cname-original");
                    assertThat(http.lastHeadAuthorization).startsWith("OSS4-HMAC-SHA256");
                } finally {
                    compatibility.shutdown();
                }
            }
        }
    }
}
