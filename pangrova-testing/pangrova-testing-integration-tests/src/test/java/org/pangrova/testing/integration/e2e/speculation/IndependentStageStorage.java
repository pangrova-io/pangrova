package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import javax.net.ssl.TrustManagerFactory;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.blob.S3BlobStorage;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

/** Real, owned versioned HTTPS MinIO and a scoped truststore for separate production JVMs. */
final class IndependentStageStorage implements AutoCloseable {
    static final String PROFILE = "stage_pilot_source";
    private static final String ACCESS = "pangrova-stage-fixture";
    private static final String PREFIX = "managed-file";
    private final String secret = UUID.randomUUID().toString();
    private final String source = "stage-pilot-" + UUID.randomUUID();
    private final String managed = "managed-pilot-" + UUID.randomUUID();
    private final String trustPassword = UUID.randomUUID().toString();
    private final String key = randomKey();
    private final Path directory;
    private final Path certificate;
    private final Path truststore;
    private GenericContainer<?> minio;
    private S3Client objects;
    private URI endpoint;
    private String backend;

    IndependentStageStorage() throws Exception {
        directory = Files.createTempDirectory("pangrova-stage-storage-");
        certificate = directory.resolve("minio.pem");
        truststore = directory.resolve("minio.p12");
        try {
            start();
        } catch (Exception | Error failure) {
            try {
                close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void start() throws Exception {
        // Trust an issuer, not a self-signed server leaf. The JVM and the scoped
        // Native exact-version reader both verify this same HTTPS endpoint.
        Path server = directory.resolve("server.pem");
        Path keyFile = directory.resolve("server-key.pem");
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("minio", "localhost", false);
            Files.copy(authority.root(), certificate);
            Files.copy(identity.certificateChain(), server);
            Files.copy(identity.privateKey(), keyFile);
        }
        var store = KeyStore.getInstance("PKCS12");
        store.load(null, null);
        try (var input = Files.newInputStream(certificate)) {
            store.setCertificateEntry("minio", CertificateFactory.getInstance("X.509").generateCertificate(input));
        }
        try (var output = Files.newOutputStream(truststore)) {
            store.store(output, trustPassword.toCharArray());
        }
        var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(store);
        minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", ACCESS).withEnv("MINIO_ROOT_PASSWORD", secret)
                .withEnv("MINIO_KMS_SECRET_KEY", "stage-pilot:" + randomKey())
                .withCopyFileToContainer(MountableFile.forHostPath(server, 0644), "/certs/public.crt")
                .withCopyFileToContainer(MountableFile.forHostPath(keyFile, 0600), "/certs/private.key")
                .withCommand("server", "--certs-dir", "/certs", "/data");
        minio.start();
        if (!List.of("localhost", "127.0.0.1", "::1").contains(minio.getHost())) {
            throw new IllegalStateException("Stage TLS fixture requires a local Docker host");
        }
        endpoint = URI.create("https://localhost:" + minio.getMappedPort(9000));
        objects = S3Client.builder().region(Region.US_EAST_1).endpointOverride(endpoint)
                .credentialsProvider(credentials())
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(managers::getTrustManagers))
                .build();
        for (String bucket : List.of(source, managed)) {
            objects.createBucket(request -> request.bucket(bucket));
            objects.putBucketVersioning(request -> request.bucket(bucket)
                    .versioningConfiguration(value -> value.status(BucketVersioningStatus.ENABLED)));
            if (objects.getBucketVersioning(request -> request.bucket(bucket)).status()
                    != BucketVersioningStatus.ENABLED) {
                throw new IllegalStateException("Fixture bucket did not enable immutable object versions");
            }
        }
        var settings = new S3BlobStorage.Settings(managed, "us-east-1", endpoint, PREFIX,
                new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""), "", true);
        try (var storage = new S3BlobStorage(objects, settings)) {
            backend = storage.backendIdentitySha256();
        }
    }

    org.pangrova.testing.testkit.security.TestJvmTrustStore trustSdkInIsolatedJvm() {
        return org.pangrova.testing.testkit.security.TestJvmTrustStore.install(truststore, trustPassword);
    }

    StaticCredentialsProvider credentials() {
        return StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS, secret));
    }

    String backendSha256() { return backend; }
    Path certificate() { return certificate; }
    String stageLocation() { return "s3://" + source + "/input"; }

    StorageProfile sourceProfile() {
        return new StorageProfile(PROFILE, StorageType.S3, source, "input", endpoint.toString(),
                "us-east-1", Map.of(), Map.of("path-style-access", "true"));
    }

    void trustCoordinator(Path root) throws Exception {
        var store = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(truststore)) {
            store.load(input, trustPassword.toCharArray());
        }
        try (var input = Files.newInputStream(root)) {
            store.setCertificateEntry("coordinator-ca", CertificateFactory.getInstance("X.509")
                    .generateCertificate(input));
        }
        try (var output = Files.newOutputStream(truststore)) {
            store.store(output, trustPassword.toCharArray());
        }
    }

    List<String> jvmOptions() {
        return List.of("-Djavax.net.ssl.trustStore=" + truststore,
                "-Djavax.net.ssl.trustStoreType=PKCS12", "-Djavax.net.ssl.trustStorePassword=" + trustPassword);
    }

    void configureEnvironment(Map<String, String> environment) {
        environment.keySet().removeIf(name -> name.startsWith("AWS_"));
        environment.put("AWS_ACCESS_KEY_ID", ACCESS);
        environment.put("AWS_SECRET_ACCESS_KEY", secret);
        environment.put("AWS_REGION", "us-east-1");
        environment.put("AWS_EC2_METADATA_DISABLED", "true");
        environment.put("PANGROVA_E2E_FILE_CAPABILITY_KEY", key);
    }

    Map<String, String> workerProperties(Path staging) {
        return Map.ofEntries(Map.entry("file.storage-backend", "s3"),
                Map.entry("file.storage-staging-root", staging.toString()),
                Map.entry("file.capability-secret-reference", "env://PANGROVA_E2E_FILE_CAPABILITY_KEY"),
                Map.entry("file.storage.s3.bucket", managed), Map.entry("file.storage.s3.region", "us-east-1"),
                Map.entry("file.storage.s3.endpoint", endpoint.toString()), Map.entry("file.storage.s3.prefix", PREFIX),
                Map.entry("file.storage.s3.sse", "AES256"), Map.entry("file.storage.s3.path-style-access", "true"));
    }

    S3Client objects() { return objects; }
    String sourceBucket() { return source; }
    String managedBucket() { return managed; }

    private static String randomKey() {
        byte[] bytes = new byte[32];
        new java.security.SecureRandom().nextBytes(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    @Override
    public void close() throws Exception {
        try (AutoCloseable container = () -> { if (minio != null) minio.stop(); };
                AutoCloseable sdk = () -> { if (objects != null) objects.close(); }) {
            // The entire disposable MinIO volume is owned by this fixture; never delete external keys.
        } finally {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }
}
