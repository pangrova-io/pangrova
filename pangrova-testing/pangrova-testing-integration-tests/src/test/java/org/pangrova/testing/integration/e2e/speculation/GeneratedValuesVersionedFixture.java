package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment;
import org.pangrova.server.bootstrap.GeneratedValuesOutputConfiguration;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.StsClient;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test-only same original signed writer/ordinary/private roles for TLS MinIO or OSS SDK wire. */
final class GeneratedValuesVersionedFixture {
    static final String PREFIX = "warehouse/generated-values";
    static final String CATALOG = "generated_store";
    private static final String ORDINARY = "PANGROVA_GENERATED_ORDINARY_FIXTURE";
    private static final String PRIVATE = "PANGROVA_GENERATED_PRIVATE_FIXTURE";
    private static final long MAX = 64L << 20;

    private final Path directory;
    private final Path coordinator;
    private final GeneratedValuesOutputConfiguration.Settings output;
    private final GeneratedValuesReadConfiguration.Settings ordinary;
    private final GeneratedValuesReadConfiguration.Settings witness;
    private final List<String> writerArgs;
    private final List<String> readerArgs;
    private final Map<String, String> environment;
    private final Path privateProbe;
    private List<String> privateArgs = List.of();

    private GeneratedValuesVersionedFixture(Path directory, Path coordinator, GeneratedValuesOutputConfiguration.Settings output,
            GeneratedValuesReadConfiguration.Settings ordinary, GeneratedValuesReadConfiguration.Settings witness,
            List<String> writerArgs, List<String> readerArgs, Map<String, String> environment, Path privateProbe) {
        this.directory = directory;
        this.coordinator = coordinator;
        this.output = output;
        this.ordinary = ordinary;
        this.witness = witness;
        this.writerArgs = List.copyOf(writerArgs);
        this.readerArgs = List.copyOf(readerArgs);
        this.environment = Map.copyOf(environment);
        this.privateProbe = privateProbe;
    }

    static GeneratedValuesVersionedFixture qualifyS3(IndependentStageStorage storage, IndependentLocalProcesses processes,
            String worker, Path root, LocalRuntimeArtifacts artifacts, byte[] inventory) throws Exception {
        String bucket = storage.sourceBucket();
        String uri = "s3://" + bucket + "/" + PREFIX;
        String endpoint = storage.directEndpoint().toString();
        var routing = Map.of("path-style-access", "true");
        try (var trusted = storage.trustSdkInIsolatedJvm();
                var sts = StsClient.builder().endpointOverride(storage.directEndpoint()).region(Region.US_EAST_1)
                        .credentialsProvider(storage.credentials()).build()) {
            var writer = session(sts, bucket, "generated-writer", List.of("s3:PutObject", "s3:GetObject",
                    "s3:GetObjectVersion", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"));
            var reader = session(sts, bucket, "generated-reader", List.of("s3:GetObjectVersion"));
            var witness = session(sts, bucket, "generated-private-reader", List.of("s3:GetObjectVersion"));
            assertThat(writer.accessKeyId()).isNotEqualTo(reader.accessKeyId()).isNotEqualTo(witness.accessKeyId());
            assertThat(reader.accessKeyId()).isNotEqualTo(witness.accessKeyId());
            String key = PREFIX + "/private-role-probe";
            String version;
            try (var owned = client(storage, writer); var serving = client(storage, reader);
                    var proving = client(storage, witness)) {
                version = owned.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("original")).versionId();
                assertThat(version).isNotBlank().isNotEqualTo("null");
                String latest = owned.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("latest")).versionId();
                assertThat(latest).isNotBlank().isNotEqualTo(version);
                requireReader(serving, bucket, key, version);
                requireReader(proving, bucket, key, version);
                assertThatThrownBy(() -> owned.putObject(r -> r.bucket(bucket).key("outside-role/probe"),
                        RequestBody.fromString("denied"))).isInstanceOfSatisfying(S3Exception.class,
                                error -> assertThat(error.statusCode()).isEqualTo(403));
            }
            // This isolated ephemeral credential is catalog-owned only for the original generated write.
            // The other two role credentials are separately named Worker-only secrets, never catalog storage.
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                sql.execute("CREATE CATALOG " + CATALOG + " WITH ('connector'='iceberg','type'='jdbc',"
                        + "'uri'='" + processes.hostJdbcUrl().replace("'", "''") + "','jdbc.user'='pangrova',"
                        + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                        + "'warehouse'='" + uri + "','native.storage.s3.endpoint'='" + endpoint + "',"
                        + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                        + "'native.storage.s3.tls-enabled'='true','native.storage.s3.access-key'='"
                        + writer.accessKeyId() + "','native.storage.s3.secret-key'='" + writer.secretAccessKey()
                        + "','native.storage.s3.security-token'='" + writer.sessionToken() + "')");
            }
            return signRoles(processes, worker, root, artifacts, inventory, uri, StorageType.S3, endpoint,
                    "us-east-1", routing, Map.of(ORDINARY, jsonCredential(reader), PRIVATE, jsonCredential(witness)),
                    "actual scoped versioned overwrite and foreign write denied; original=" + version,
                    "actual independent exact original version read; latest and writes denied; original=" + version,
                    "independent exact version reader; latest and writes denied; original=" + version);
        }
    }

    /** OSS is the official SDK against the existing local protocol fixture, not independent cloud IAM. */
    static GeneratedValuesVersionedFixture qualifyOss(GeneratedValuesOssObjects oss,
            IndependentLocalProcesses processes, String worker, Path root, LocalRuntimeArtifacts artifacts,
            byte[] inventory) throws Exception {
        String version = oss.probeOriginal();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance','warehouse'='"
                + oss.root() + "','native.storage.oss.endpoint'='" + oss.endpoint()
                + "','native.storage.oss.region'='cn-hangzhou','native.storage.oss.path-style-access'='true',"
                + "'native.storage.oss.tls-enabled'='true','native.storage.oss.access-key'='"
                + GeneratedValuesOssObjects.WRITE + "','native.storage.oss.secret-key'='"
                + GeneratedValuesOssObjects.WRITE_SECRET + "')",
                org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS);
        return signRoles(processes, worker, root, artifacts, inventory, oss.root(), StorageType.OSS, oss.endpoint(),
                "cn-hangzhou", Map.of("path-style-access", "true"),
                Map.of(ORDINARY, oss.ordinaryCredential(), PRIVATE, oss.privateCredential()),
                "official OSS SDK wire versioned overwrite; no cloud authorization claim; original=" + version,
                "official OSS SDK wire exact version; no cloud authorization claim; original=" + version,
                "distinct private SDK wire exact original; no cloud authorization claim; original=" + version);
    }

    private static GeneratedValuesVersionedFixture signRoles(IndependentLocalProcesses processes, String worker, Path root,
            LocalRuntimeArtifacts artifacts, byte[] inventory, String uri, StorageType provider, String endpoint,
            String region, Map<String, String> routing, Map<String, String> environment, String writeProof,
            String readProof, String privateProof) throws Exception {
        var catalog = processes.catalogBinding(CATALOG);
        var output = new GeneratedValuesOutputConfiguration.Settings(worker, ProcessSecurityAuthority.TENANT,
                uri, provider, endpoint, region, routing, catalog.toByteArray(), MAX);
        var writeGeometry = new GeneratedValuesOutputConfiguration(worker, ProcessSecurityAuthority.TENANT,
                uri, provider, endpoint, region, routing, catalog, MAX);
        var ordinary = new GeneratedValuesReadConfiguration.Settings(worker, ProcessSecurityAuthority.TENANT,
                uri, provider, endpoint, region, routing, catalog.toByteArray(), MAX, "env://" + ORDINARY);
        var privateSettings = new GeneratedValuesReadConfiguration.Settings(worker, ProcessSecurityAuthority.TENANT,
                uri, provider, endpoint, region, routing, catalog.toByteArray(), MAX, "env://" + PRIVATE);
        Path writerReport = Files.writeString(root.resolve("actual-versioned-generated-write"), writeProof);
        Path ordinaryReport = Files.writeString(root.resolve("actual-versioned-generated-read"), readProof);
        Path privateProbe = Files.writeString(root.resolve("actual-private-reader-probe"), privateProof);
        var source = LocalRuntimeArtifacts.fixtureReleaseSourceCommit();
        var writerArgs = LocalReleaseEvidence.GENERATED_VALUES_OUTPUT.signedArguments(
                Files.createDirectory(root.resolve("writer")), artifacts, source,
                "GENERATED_VALUES:VERSIONED_OUTPUT_V1:" + writeGeometry.sha256(),
                Map.of(TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT, writerReport), inventory);
        var readerArgs = LocalReleaseEvidence.GENERATED_VALUES_READ.signedArguments(
                Files.createDirectory(root.resolve("ordinary")), artifacts, source,
                "GENERATED_VALUES:VERSIONED_READ_V1:" + ordinary.geometry().sha256(),
                Map.of(TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ, ordinaryReport), inventory);
        return new GeneratedValuesVersionedFixture(root, artifacts.roleArtifact("coordinator"), output, ordinary,
                privateSettings, writerArgs, readerArgs, environment, privateProbe);
    }

    private static software.amazon.awssdk.services.sts.model.Credentials session(StsClient sts, String bucket,
            String role, List<String> actions) {
        String resource = "arn:aws:s3:::" + bucket + "/" + PREFIX + "/*";
        var statements = new ArrayList<Map<String, Object>>();
        statements.add(Map.of("Effect", "Allow", "Action", actions, "Resource", List.of(resource)));
        if (actions.contains("s3:PutObject")) {
            statements.add(Map.of("Effect", "Allow", "Action", List.of("s3:GetBucketVersioning", "s3:GetBucketLocation"),
                    "Resource", List.of("arn:aws:s3:::" + bucket)));
            statements.add(Map.of("Effect", "Allow", "Action", List.of("s3:ListBucket"),
                    "Resource", List.of("arn:aws:s3:::" + bucket),
                    "Condition", Map.of("StringLike", Map.of("s3:prefix", PREFIX + "*"))));
        } else {
            // MinIO may additionally check GetObject for a versioned request. An exact fixture UUID,
            // never the latest key or an unversioned HEAD, is the only permitted additional action.
            statements.add(Map.of("Effect", "Allow", "Action", List.of("s3:GetObject"), "Resource", List.of(resource),
                    "Condition", Map.of("StringLike", Map.of("s3:versionid", "????????-????-????-????-????????????"))));
        }
        String policy = JsonMapperFactory.shared().valueToTree(
                Map.of("Version", "2012-10-17", "Statement", statements)).toString();
        return sts.assumeRole(r -> r.roleArn("arn:aws:iam::123456789012:role/" + role)
                .roleSessionName(role).durationSeconds(1800).policy(policy)).credentials();
    }

    private static S3Client client(IndependentStageStorage storage,
            software.amazon.awssdk.services.sts.model.Credentials credentials) {
        return S3Client.builder().endpointOverride(storage.directEndpoint()).region(Region.US_EAST_1)
                .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(AwsSessionCredentials.create(
                        credentials.accessKeyId(), credentials.secretAccessKey(), credentials.sessionToken()))).build();
    }

    private static void requireReader(S3Client client, String bucket, String key, String version) {
        var exact = client.getObjectAsBytes(r -> r.bucket(bucket).key(key).versionId(version));
        assertThat(exact.response().versionId()).isEqualTo(version);
        assertThat(exact.asUtf8String()).isEqualTo("original");
        assertThatThrownBy(() -> client.getObjectAsBytes(r -> r.bucket(bucket).key(key)))
                .isInstanceOfSatisfying(S3Exception.class, error -> assertThat(error.statusCode()).isEqualTo(403));
        assertThatThrownBy(() -> client.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("denied")))
                .isInstanceOfSatisfying(S3Exception.class, error -> assertThat(error.statusCode()).isEqualTo(403));
    }

    private static String jsonCredential(software.amazon.awssdk.services.sts.model.Credentials credentials) {
        return JsonMapperFactory.shared().valueToTree(Map.of("access-key-id", credentials.accessKeyId(),
                "secret-access-key", credentials.secretAccessKey(), "session-token", credentials.sessionToken()))
                .toString();
    }

    Map<String, String> readerEnvironment() { return environment; }

    void qualifyPrivate(LocalRuntimeArtifacts artifacts, byte[] inventory, Path observedReport) throws Exception {
        if (!privateArgs.isEmpty()) throw new IllegalStateException("Private generated fixture already signed");
        Path privateRoot = Files.createDirectory(directory.resolve("private"));
        var report = Files.writeString(privateRoot.resolve("private-original-model-and-versioned-proof"),
                "independent-provider-private-probe=" + LocalRuntimeArtifacts.hash(privateProbe) + "\n"
                        + "actual-original-generated-model-roster=" + LocalRuntimeArtifacts.hash(observedReport));
        privateArgs = LocalReleaseEvidence.GENERATED_INPUT_WITNESS_REMOTE.signedArguments(privateRoot,
                artifacts, LocalRuntimeArtifacts.fixtureReleaseSourceCommit(),
                "GENERATED_INPUT_WITNESS:VERSIONED_READ_V1:"
                        + GeneratedInputWitnessVersionedDeployment.configurationSha256(witness.geometry()),
                Map.of(TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ, report), inventory);
    }

    List<String> workerArguments() throws Exception {
        var args = new ArrayList<>(writerArgs);
        args.addAll(readerArgs);
        args.addAll(List.of("--generated-values-output-coordinator-artifact", coordinator.toString(),
                "--generated-values-read-coordinator-artifact", coordinator.toString(),
                "--generated-values-output-settings", write("worker-output", output),
                "--generated-values-read-settings", write("worker-ordinary", ordinary)));
        if (!privateArgs.isEmpty()) {
            args.addAll(privateArgs);
            args.addAll(List.of("--generated-input-witness-remote-coordinator-artifact", coordinator.toString(),
                    "--generated-input-witness-remote-settings", write("private-settings", witness)));
        }
        return List.copyOf(args);
    }

    List<String> coordinatorArguments(WorkerExecutionIdentity identity) throws Exception {
        var args = new ArrayList<>(writerArgs);
        args.addAll(readerArgs);
        args.addAll(List.of("--generated-values-output-settings",
                write("coordinator-output", Map.of("output", output, "identity", identity)),
                "--generated-values-read-settings", write("coordinator-ordinary", Map.of("read", ordinary,
                        "identity", identity))));
        if (!privateArgs.isEmpty()) {
            args.addAll(privateArgs);
            args.addAll(List.of("--generated-input-witness-remote-settings", write("private-settings", witness)));
        }
        return List.copyOf(args);
    }

    private String write(String name, Object value) throws Exception {
        Path path = directory.resolve(name + ".json");
        JsonMapperFactory.shared().writeValue(path.toFile(), value);
        return path.toString();
    }

    /** Independent physical oracle deliberately replaces only the latest version after exact verified original read. */
    static byte[] readOriginalThenReplaceLatest(IndependentStageStorage storage, String uri, long size, String sha,
            String provider, String key, String version) throws java.io.IOException {
        assertThat(provider).isEqualTo("S3");
        assertThat(size).isBetween(1L, 4L * 1024 * 1024);
        assertThat(key).startsWith(PREFIX + "/v2/tenants/");
        assertThat(uri).isEqualTo("s3://" + storage.sourceBucket() + "/" + key);
        assertThat(version).isNotBlank().isNotEqualTo("null");
        byte[] bytes;
        try (var original = storage.objects().getObject(r -> r.bucket(storage.sourceBucket()).key(key)
                .versionId(version))) {
            boolean consumed = false;
            try {
                assertThat(original.response().versionId()).isEqualTo(version);
                bytes = original.readNBytes(Math.toIntExact(size) + 1);
                assertThat(bytes).hasSize(Math.toIntExact(size));
                consumed = true;
            } finally {
                // A failed or oversized provider response must not be drained by the HTTP client.
                if (!consumed) original.abort();
            }
        }
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(sha);
        var replacement = storage.objects().putObject(r -> r.bucket(storage.sourceBucket()).key(key),
                RequestBody.fromString("deliberately different latest version"));
        assertThat(replacement.versionId()).isNotBlank().isNotEqualTo(version);
        return bytes;
    }
}
