package org.pangrova.testing.integration.e2e.shuffle;

import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.testing.testkit.MetaShuffleAuthority;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.UUID;

/** Signed MetaServer custody, execution leases and immutable MinIO backend. */
final class ActualShuffleBackend implements AutoCloseable {
    static final String CREDENTIAL_LOCK = "pangrova-shuffle-acceptance-aws-properties";
    private static final String ACCESS_KEY = "pangrova-shuffle-test";
    private static final String SECRET_KEY = "pangrova-shuffle-test-secret";
    private final String bucket = "shuffle-acceptance-" + UUID.randomUUID();
    private final String previousAccess = System.getProperty("aws.accessKeyId");
    private final String previousSecret = System.getProperty("aws.secretAccessKey");
    private final Path directory;
    private S3Client objects;

    private TestTlsAuthority tls;
    private TestTlsAuthority.Identity coordinator;
    private TestTlsAuthority.Identity worker;
    private TestTlsAuthority.Identity service;
    private MetaShuffleAuthority authority;

    ActualShuffleBackend(Path directory) throws Exception {
        this.directory = Files.createDirectories(directory);
        try {
            tls = new TestTlsAuthority(directory);
            coordinator = tls.issue("coordinator", "shuffle-coordinator", false);
            worker = tls.issue("worker", "shuffle-worker", false);
            service = tls.issue("service", "localhost", false);
            authority = MetaShuffleAuthority.start(directory, service.certificateChain(), tls.root());
            byte[] secret = new byte[32];
            new SecureRandom().nextBytes(secret);
            Files.write(directory.resolve("capability-secret"), secret);
            initializeObjects();
        } catch (Exception | Error failure) {
            try { close(); } catch (Exception | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private void initializeObjects() {
        objects = S3Client.builder().region(Region.US_EAST_1).endpointOverride(endpoint())
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build();
        objects.createBucket(request -> request.bucket(bucket));
        System.setProperty("aws.accessKeyId", ACCESS_KEY);
        System.setProperty("aws.secretAccessKey", SECRET_KEY);
    }

    int uploadedObjects() { return objects.listObjectsV2(request -> request.bucket(bucket)).keyCount(); }
    MetaShuffleAuthority anchors() { return authority; }
    Path certificate() { return service.certificateChain(); }
    Path privateKey() { return service.privateKey(); }
    Path coordinatorCertificate() { return coordinator.certificateChain(); }
    Path coordinatorPrivateKey() { return coordinator.privateKey(); }
    Path workerCertificate() { return worker.certificateChain(); }
    Path workerPrivateKey() { return worker.privateKey(); }
    Path trustedPeers() { return tls.root(); }

    ShuffleServiceConfig.Meta metaConfig() {
        return ShuffleMetaDeployment.config(authority.deployment());
    }

    ShuffleServiceConfig.ObjectStorage objectConfig() {
        return new ShuffleServiceConfig.ObjectStorage(bucket, "acceptance", "us-east-1", endpoint(),
                true, false, Duration.ofSeconds(30), Duration.ofSeconds(10));
    }

    ShuffleServiceConfig.Security securityConfig() {
        return new ShuffleServiceConfig.Security(certificate(), privateKey(), authority.trust(),
                directory.resolve("capability-secret"), java.util.List.of("shuffle-coordinator"), Duration.ofMinutes(5));
    }

    private static URI endpoint() {
        return URI.create("http://" + ObjectContainer.MINIO.getHost() + ":"
                + ObjectContainer.MINIO.getMappedPort(9000));
    }

    @Override
    public void close() throws Exception {
        Exception failure = null;
        for (AutoCloseable owner : new AutoCloseable[]{objects, authority, tls}) {
            if (owner == null) continue;
            try { owner.close(); } catch (Exception cleanup) {
                if (failure == null) failure = cleanup; else failure.addSuppressed(cleanup);
            }
        }
        restore("aws.accessKeyId", previousAccess);
        restore("aws.secretAccessKey", previousSecret);
        if (failure != null) throw failure;
    }

    private static void restore(String name, String previous) {
        if (previous == null) System.clearProperty(name); else System.setProperty(name, previous);
    }

    private static final class ObjectContainer {
        private static final GenericContainer<?> MINIO = start();

        private static GenericContainer<?> start() {
            var container = org.pangrova.testing.testkit.MinioContainer.create()
                    .withExposedPorts(9000)
                    .withEnv("MINIO_ROOT_USER", ACCESS_KEY).withEnv("MINIO_ROOT_PASSWORD", SECRET_KEY)
                    .withCommand("server", "/data")
                    .waitingFor(Wait.forHttp("/minio/health/ready").forPort(9000));
            container.start();
            Runtime.getRuntime().addShutdownHook(new Thread(container::stop, "shuffle-minio-owner-shutdown"));
            return container;
        }
    }
}
