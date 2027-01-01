package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;

import javax.net.ssl.TrustManagerFactory;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.blob.S3BlobStorage;
import org.pangrova.filesystem.s3.blob.S3BlobStorageSettingsParser;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.http.apache5.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.S3Exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    private TrustManagerFactory minioTrust;
    private NativeProofRoles nativeRoles;
    private boolean nativeProvisioningStarted;
    private URI endpoint;
    private String backend;
    private FrozenStageS3Route exact;
    private FrozenStageS3Route retainedMedia;

    IndependentStageStorage() throws Exception {
        this(false, false, false);
    }

    static IndependentStageStorage frozenStage() throws Exception {
        return new IndependentStageStorage(true, false, false);
    }

    /** The original source is retained; the distinct index-output bucket must still permit exact-version GC. */
    static IndependentStageStorage nativeIndex() throws Exception {
        var storage=new IndependentStageStorage(false,false,true);
        try {
            var store=storage.objects();
            store.putObjectLockConfiguration(r->r.bucket(storage.managedBucket()).objectLockConfiguration(c->c
                    .objectLockEnabled(software.amazon.awssdk.services.s3.model.ObjectLockEnabled.ENABLED)
                    .rule(rule->rule.defaultRetention(v->v.mode(software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode.COMPLIANCE).days(1)))));
            var installed=store.getObjectLockConfiguration(r->r.bucket(storage.managedBucket())).objectLockConfiguration();
            if(installed.rule().defaultRetention().mode()!=software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode.COMPLIANCE
                    ||installed.rule().defaultRetention().days()!=1 || storage.managedBucket().equals(storage.sourceBucket()))
                throw new IllegalStateException("Original Native index source not independently protected");
            return storage;
        } catch(Exception|Error failure) {
            try {storage.close();}catch(Exception cleanup){failure.addSuppressed(cleanup);}throw failure;
        }
    }

    static IndependentStageStorage retainedMedia() throws Exception {
        return new IndependentStageStorage(false, true, false);
    }

    static IndependentStageStorage frozenManagedDataset() throws Exception {
        return new IndependentStageStorage(true, false, true);
    }

    private IndependentStageStorage(boolean frozen, boolean media, boolean managedObjectLock) throws Exception {
        directory = Files.createTempDirectory("pangrova-stage-storage-");
        certificate = directory.resolve("minio.pem");
        truststore = directory.resolve("minio.p12");
        try {
            start(frozen, media, managedObjectLock);
        } catch (Exception | Error failure) {
            try {
                close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void start(boolean frozen, boolean media, boolean managedObjectLock) throws Exception {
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
        minioTrust = managers;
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
        var clientBuilder = S3Client.builder().region(Region.US_EAST_1).endpointOverride(endpoint)
                .credentialsProvider(credentials())
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(managers::getTrustManagers));
        if (media || managedObjectLock) clientBuilder.addPlugin(software.amazon.awssdk.services.s3.LegacyMd5Plugin.create());
        objects = clientBuilder.build();
        for (String bucket : List.of(source, managed)) {
            objects.createBucket(request -> {
                request.bucket(bucket);
                if ((media && bucket.equals(source)) || (managedObjectLock && bucket.equals(managed))) {
                    request.objectLockEnabledForBucket(true);
                }
            });
            objects.putBucketVersioning(request -> request.bucket(bucket)
                    .versioningConfiguration(value -> value.status(BucketVersioningStatus.ENABLED)));
            if (objects.getBucketVersioning(request -> request.bucket(bucket)).status()
                    != BucketVersioningStatus.ENABLED) {
                throw new IllegalStateException("Fixture bucket did not enable immutable object versions");
            }
        }
        if (media) {
            retainedMedia = new FrozenStageS3Route(directory, endpoint, source, "input");
            trust("stage-owner", directory.resolve("stage-owner.pem"));
        }
        if (frozen) {
            exact = new FrozenStageS3Route(directory, endpoint, managed, PREFIX);
            trust("stage-owner", directory.resolve("stage-owner.pem"));
            backend = checkedBackendIdentity();
        } else {
            var settings = S3BlobStorageSettingsParser.parse(workerProperties(directory));
            try (var storage = new S3BlobStorage(objects, settings)) {
                backend = storage.backendIdentitySha256();
            }
        }
    }

    private String checkedBackendIdentity() throws Exception {
        var config = new HashMap<>(workerProperties(directory));
        var settings = S3BlobStorageSettingsParser.parse(config);
        // The direct MinIO client is only an independent observer of the frozen managed objects.
        try (var observer = new S3BlobStorage(objects, settings)) {
            assertThatThrownBy(observer::backendIdentitySha256)
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("client endpoint differs");
        }
        var installed = BlobStorageFactory.select(config, ServiceLoader.load(BlobStorageFactory.class));
        assertThat(installed.exactManagedLocation(config)).isPresent();
        config.put("file.storage.s3.endpoint", endpoint.toString());
        assertThat(installed.exactManagedLocation(config)).as("custom route with owner").isEmpty();
        config.put("file.storage.s3.endpoint", FrozenStageS3Route.ENDPOINT.toString());
        config.remove("file.storage.s3.expected-bucket-owner");
        assertThat(installed.exactManagedLocation(config)).as("standard route without owner").isEmpty();

        var store = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(truststore)) {
            store.load(input, trustPassword.toCharArray());
        }
        var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(store);
        minioTrust = managers;
        var proxy = ProxyConfiguration.builder().endpoint(exact.proxy()).nonProxyHosts(Set.of())
                .useEnvironmentVariableValues(false).useSystemPropertyValues(false).build();
        try (var client = S3Client.builder().region(Region.US_EAST_1).endpointOverride(FrozenStageS3Route.ENDPOINT)
                .credentialsProvider(credentials()).serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true).build())
                .httpClientBuilder(Apache5HttpClient.builder().proxyConfiguration(proxy)
                        .tlsTrustManagersProvider(managers::getTrustManagers)).build();
                var storage = new S3BlobStorage(client, settings)) {
            assertThat(client.getBucketVersioning(request -> request.bucket(managed)
                    .expectedBucketOwner(FrozenStageS3Route.OWNER)).status()).isEqualTo(BucketVersioningStatus.ENABLED);
            assertThatThrownBy(() -> client.getBucketVersioning(request -> request.bucket(managed)))
                    .isInstanceOfSatisfying(S3Exception.class,
                            failure -> assertThat(failure.statusCode()).isEqualTo(403));
            assertThatThrownBy(() -> client.getBucketVersioning(request -> request.bucket(managed)
                    .expectedBucketOwner("123456789013")))
                    .isInstanceOfSatisfying(S3Exception.class,
                            failure -> assertThat(failure.statusCode()).isEqualTo(403));
            return storage.backendIdentitySha256();
        }
    }

    void requireOriginalTraffic() {
        exact.requireOriginalTraffic();
    }

    void allowRetirement(String objectKey, String version) {
        exact.allowRetirement(objectKey, version);
    }

    void requireExactTraffic() {
        exact.requireRetirementTraffic();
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

    int retainedMediaRequests() { return retainedMedia.retainedMediaRequests(); }

    int managedQualificationRequests() { return exact.retainedMediaRequests(); }

    void requireRetainedMediaTraffic() {
        retainedMedia.requireRetainedMediaTraffic();
    }

    StorageProfile sourceProfile() {
        if (retainedMedia != null) {
            return new StorageProfile(PROFILE, StorageType.S3, source, "input",
                    FrozenStageS3Route.ENDPOINT.toString(), "us-east-1", Map.of(),
                    Map.of("path-style-access", "true", StorageProfile.EXPECTED_BUCKET_OWNER, FrozenStageS3Route.OWNER));
        }
        return new StorageProfile(PROFILE, StorageType.S3, source, "input", endpoint.toString(),
                "us-east-1", Map.of(), Map.of("path-style-access", "true"));
    }

    /** Trust an additional isolated test-only OSS issuer in the same process truststore. */
    void trustGeneratedFixture(Path root) throws Exception {
        trust("generated-oss", root);
    }

    void trustCoordinator(Path root) throws Exception {
        trust("coordinator-ca", root);
    }

    private void trust(String alias, Path root) throws Exception {
        var store = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(truststore)) {
            store.load(input, trustPassword.toCharArray());
        }
        try (var input = Files.newInputStream(root)) {
            store.setCertificateEntry(alias, CertificateFactory.getInstance("X.509")
                    .generateCertificate(input));
        }
        try (var output = Files.newOutputStream(truststore)) {
            store.store(output, trustPassword.toCharArray());
        }
    }

    List<String> jvmOptions() {
        var options = new ArrayList<>(List.of("-Djavax.net.ssl.trustStore=" + truststore,
                "-Djavax.net.ssl.trustStoreType=PKCS12", "-Djavax.net.ssl.trustStorePassword=" + trustPassword));
        if (exact != null) options.addAll(exact.options());
        if (retainedMedia != null) options.addAll(retainedMedia.options());
        return List.copyOf(options);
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
        var config = new HashMap<>(Map.ofEntries(Map.entry("file.storage-backend", "s3"),
                Map.entry("file.storage-staging-root", staging.toString()),
                Map.entry("file.capability-secret-reference", "env://PANGROVA_E2E_FILE_CAPABILITY_KEY"),
                Map.entry("file.storage.s3.bucket", managed), Map.entry("file.storage.s3.region", "us-east-1"),
                Map.entry("file.storage.s3.endpoint", endpoint.toString()), Map.entry("file.storage.s3.prefix", PREFIX),
                Map.entry("file.storage.s3.sse", "AES256"), Map.entry("file.storage.s3.path-style-access", "true")));
        if (exact != null) {
            config.put("file.storage.s3.endpoint", FrozenStageS3Route.ENDPOINT.toString());
            config.put("file.storage.s3.expected-bucket-owner", FrozenStageS3Route.OWNER);
        }
        return Map.copyOf(config);
    }

    /** Direct actual TLS MinIO endpoint, separate from the Stage retained read proxy. */
    URI directEndpoint() { return endpoint; }

    S3Client objects() { return objects; }

    /** No new allocation after a failed or indeterminate installation on this store. */
    synchronized NativeProofRoles nativeProofRoles() throws java.io.IOException {
        if (nativeRoles != null) return nativeRoles;
        if (nativeProvisioningStarted) throw new java.io.IOException("Original native provisioning did not finish");
        nativeProvisioningStarted = true;
        nativeRoles = NativeProofRoles.create(minio, endpoint, minioTrust, objects, certificate);
        return nativeRoles;
    }
    String sourceBucket() { return source; }
    String managedBucket() { return managed; }

    org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring retainedStageKeys(
            org.pangrova.file.api.FileCapabilityKeys deployment) {
        return org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring.resolve(
                deployment.activeGeneration(), deployment.generations(), reference -> {
                    var installed = org.pangrova.security.api.secret.SecretReference.of("ENV", "PANGROVA_E2E_FILE_CAPABILITY_KEY");
                    if (!installed.equals(reference)) throw new IllegalArgumentException("Foreign Stage key reference");
                    return key;
                });
    }

    org.pangrova.filesystem.api.object.ObjectLocation managedLocation() {
        var config = new org.pangrova.config.file.FileStorageConfig(workerProperties(directory));
        return org.pangrova.filesystem.api.blob.BlobStorageFactory.requireExactManagedLocation(config.providerProperties(),
                java.util.ServiceLoader.load(org.pangrova.filesystem.api.blob.BlobStorageFactory.class));
    }

    private static String randomKey() {
        byte[] bytes = new byte[32];
        new java.security.SecureRandom().nextBytes(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    @Override
    public void close() throws Exception {
        try (AutoCloseable container = () -> { if (minio != null) minio.stop(); };
                AutoCloseable sdk = () -> { if (objects != null) objects.close(); };
                var roles = nativeRoles; var route = exact; var mediaRoute = retainedMedia) {
            // The entire disposable MinIO volume is owned by this fixture; never delete external keys.
        } finally {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }
}
