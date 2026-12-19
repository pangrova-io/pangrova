package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.StsClient;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test-only enrollment over one actually versioned object and a read-only STS session. */
final class NativeIndexFixture {
    static final String READER = "PANGROVA_INDEX_READER_TEST";
    private static final long MAX_BYTES = 64L << 20;
    private static final String REFERENCE = "env://" + READER;
    static final String PREFIX = "warehouse/indexes";
    private final String readCredential;
    private final String version;
    private final NativeIndexDeploymentInputs.OutputSettings output;

    private NativeIndexFixture(NativeIndexDeploymentInputs.OutputSettings output, String readCredential, String version) {
        this.output = output;
        this.readCredential = readCredential;
        this.version = version;
    }

    String readCredential() { return readCredential; }

    static NativeIndexFixture qualify(IndependentStageStorage storage, IndependentLocalProcesses processes) throws Exception {
        var output = createCatalog(processes, storage);
        var endpoint = URI.create(storage.sourceProfile().endpoint());
        String bucket = storage.sourceBucket();
        String key = PREFIX + "/probe";
        var probe = storage.objects().putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("original"));
        assertThat(probe.versionId()).isNotBlank().isNotEqualTo("null");
        storage.objects().putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("later"));
        try (var trusted = storage.trustSdkInIsolatedJvm();
             var sts = StsClient.builder().endpointOverride(endpoint).region(Region.US_EAST_1)
                     .credentialsProvider(storage.credentials()).build()) {
            var policy = JsonMapperFactory.shared().writeValueAsString(Map.of("Version", "2012-10-17",
                    "Statement", List.of(Map.of("Effect", "Allow", "Action", List.of("s3:GetObject", "s3:GetObjectVersion"),
                            "Resource", List.of("arn:aws:s3:::" + bucket + "/" + PREFIX + "/*")))));
            var session = sts.assumeRole(r -> r.roleArn("arn:aws:iam::123456789012:role/index-reader")
                    .roleSessionName("test-index-reader").durationSeconds(1800).policy(policy)).credentials();
            try (var reader = S3Client.builder().region(Region.US_EAST_1).endpointOverride(endpoint)
                    .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(AwsSessionCredentials.create(
                            session.accessKeyId(), session.secretAccessKey(), session.sessionToken()))).build()) {
                assertThat(reader.getObjectAsBytes(r -> r.bucket(bucket).key(key).versionId(probe.versionId()))
                        .asUtf8String()).isEqualTo("original");
                assertThatThrownBy(() -> reader.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("denied")))
                        .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(403));
            }
            String credential = JsonMapperFactory.shared().writeValueAsString(Map.of("access-key-id", session.accessKeyId(),
                    "secret-access-key", session.secretAccessKey(), "session-token", session.sessionToken()));
            return new NativeIndexFixture(output, credential, probe.versionId());
        }
    }

    private static NativeIndexDeploymentInputs.OutputSettings createCatalog(
            IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        var keys = storage.credentials().resolveCredentials();
        String endpoint = storage.sourceProfile().endpoint();
        String bucket = "s3://" + storage.sourceBucket();
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE CATALOG index_store WITH ('connector'='iceberg','type'='jdbc',"
                    + "'uri'='" + processes.hostJdbcUrl().replace("'", "''") + "','jdbc.user'='pangrova',"
                    + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                    + "'warehouse'='" + bucket + "/warehouse','native.storage.s3.endpoint'='" + endpoint + "',"
                    + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                    + "'native.storage.s3.tls-enabled'='true','native.storage.s3.access-key'='" + keys.accessKeyId()
                    + "','native.storage.s3.secret-key'='" + keys.secretAccessKey() + "')");
        }
        var descriptor = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                .getCatalogDescriptor("index_store").orElseThrow();
        return new NativeIndexDeploymentInputs.OutputSettings(ProcessSecurityAuthority.TENANT,
                bucket + "/" + PREFIX, StorageType.S3, endpoint, "us-east-1", Map.of("path-style-access", "true"),
                CatalogExecutionBindingFactory.from(descriptor).toByteArray(), MAX_BYTES, MAX_BYTES);
    }

    Roles sign(Path root, LocalRuntimeArtifacts artifacts, String id, byte[] inventory) throws Exception {
        var geometry = output.geometry();
        var read = new NativeIndexDeploymentInputs.Settings(output.tenant(), output.root(), output.provider(),
                output.endpoint(), output.region(), output.routingOptions(), output.catalogBinding(), output.readBytes(),
                output.writeBytes(), REFERENCE);
        var writer = Files.createDirectory(root.resolve("output"));
        var reader = Files.createDirectory(root.resolve("reader"));
        var revision = Files.writeString(writer.resolve("writer-proof"), "Versioned overwrite " + version);
        var verified = Files.writeString(reader.resolve("reader-proof"), "Exact original version and write denied " + version);
        var source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var args = new ArrayList<>(LocalReleaseEvidence.NATIVE_INDEX_OUTPUT.signedArguments(writer, artifacts, source,
                "NATIVE_INDEX:VERSIONED_OUTPUT_V1:" + geometry.sha256(),
                Map.of(TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT, revision), inventory));
        args.addAll(LocalReleaseEvidence.NATIVE_INDEX_READ.signedArguments(reader, artifacts, source,
                "NATIVE_INDEX:VERSIONED_READ_V1:" + NativeIndexDeploymentInputs.readConfigurationSha256(id, geometry, REFERENCE),
                Map.of(TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ, verified), inventory));
        return new Roles(root, artifacts.roleArtifact("coordinator"), List.copyOf(args), output, read);
    }

    record Roles(Path root, Path coordinator, List<String> arguments, NativeIndexDeploymentInputs.OutputSettings output,
            NativeIndexDeploymentInputs.Settings read) {
        List<String> workerArguments() throws Exception {
            var args = new ArrayList<>(arguments);
            for (var role : List.of("output", "read")) {
                args.addAll(List.of("--native-index-" + role + "-coordinator-artifact", coordinator.toString()));
            }
            return settings(args, "worker", output, read);
        }

        List<String> coordinatorArguments(WorkerRegistrationRequest live) throws Exception {
            return settings(new ArrayList<>(arguments), "coordinator",
                    Map.of("output", output, "writers", List.of(Map.of("workerId", live.workerId(),
                            "executionIdentity", live.workerExecutionIdentity()))),
                    Map.of("read", read, "workerId", live.workerId(), "executionIdentity", live.workerExecutionIdentity()));
        }

        private List<String> settings(List<String> args, String name, Object writer, Object reader) throws Exception {
            var mapper = JsonMapperFactory.shared();
            for (var item : Map.of("output", writer, "read", reader).entrySet()) {
                Path file = Files.write(root.resolve(name + "-" + item.getKey() + ".json"),
                        mapper.writeValueAsBytes(item.getValue()));
                args.addAll(List.of("--native-index-" + item.getKey() + "-settings", file.toString()));
            }
            return List.copyOf(args);
        }
    }
}
