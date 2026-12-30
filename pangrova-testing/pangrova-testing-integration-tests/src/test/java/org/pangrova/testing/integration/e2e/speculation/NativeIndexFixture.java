package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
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
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test-only enrollment over one actually versioned object and a read-only STS session. */
final class NativeIndexFixture {
    static final String READER = "PANGROVA_INDEX_READER_TEST";
    static final String RETIREMENT = "PANGROVA_INDEX_RETIREMENT_TEST";
    private static final String RETIREMENT_REF = "env://" + RETIREMENT;
    private static final long MAX_BYTES = 64L << 20;
    private static final String REFERENCE = "env://" + READER;
    static final String PREFIX = "warehouse/indexes";
    private final String readCredential;
    private final String version;
    private final Optional<Retirement> retirement;
    private final NativeIndexDeploymentInputs.OutputSettings output;

    private NativeIndexFixture(NativeIndexDeploymentInputs.OutputSettings output, String readCredential, String version) {
        this(output, readCredential, version, Optional.empty());
    }

    private NativeIndexFixture(NativeIndexDeploymentInputs.OutputSettings output, String readCredential,
            String version, Optional<Retirement> retirement) {
        this.retirement = retirement;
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

    Optional<String> retirementCredential() {
        return retirement.map(owner -> owner.credential);
    }

    /** Qualify a distinct Coordinator credential against the same exact provider used by the GC sweep. */
    static NativeIndexFixture qualifyRetirement(IndependentStageStorage storage, IndependentLocalProcesses processes)
            throws Exception {
        var serving = qualify(storage, processes);
        var endpoint = URI.create(storage.sourceProfile().endpoint());
        String bucket = storage.sourceBucket();
        try (var trusted = storage.trustSdkInIsolatedJvm();
                var sts = StsClient.builder().endpointOverride(endpoint).region(Region.US_EAST_1)
                        .credentialsProvider(storage.credentials()).build()) {
            // This MinIO checks DeleteObject as well as DeleteObjectVersion. Require its
            // UUID version on the former so an unversioned delete cannot create a marker.
            var resources = List.of("arn:aws:s3:::" + bucket + "/" + PREFIX + "/*");
            var policy = JsonMapperFactory.shared().writeValueAsString(Map.of("Version", "2012-10-17",
                    "Statement", List.of(
                            Map.of("Effect", "Allow", "Resource", resources, "Action",
                                    List.of("s3:GetObjectVersion", "s3:DeleteObjectVersion")),
                            Map.of("Effect", "Allow", "Resource", resources, "Action", List.of("s3:DeleteObject"),
                                    "Condition", Map.of("StringLike",
                                            Map.of("s3:versionid", "????????-????-????-????-????????????"))))));
            var session = sts.assumeRole(r -> r.roleArn("arn:aws:iam::123456789012:role/index-retirement")
                    .roleSessionName("test-index-retirement").durationSeconds(1800).policy(policy)).credentials();
            var credentials = Map.of("access-key-id", session.accessKeyId(), "secret-access-key", session.secretAccessKey(),
                    "session-token", session.sessionToken());
            try (var client = S3Client.builder().endpointOverride(endpoint).region(Region.US_EAST_1)
                    .forcePathStyle(true).credentialsProvider(StaticCredentialsProvider.create(AwsSessionCredentials.create(
                            session.accessKeyId(), session.secretAccessKey(), session.sessionToken()))).build()) {
                var proof = serving.probeRetirement(storage, client, credentials);
                var owner = new Retirement(JsonMapperFactory.shared().writeValueAsString(credentials), proof);
                return new NativeIndexFixture(serving.output, serving.readCredential, serving.version, Optional.of(owner));
            }
        }
    }

    private byte[] probeRetirement(IndependentStageStorage storage, S3Client client, Map<String, String> credentials)
            throws Exception {
        String bucket = storage.sourceBucket();
        String key = PREFIX + "/retirement-probe";
        var original = storage.objects().putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("retire"));
        var latest = storage.objects().putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("preserve"));
        assertThat(original.versionId()).isNotBlank().isNotEqualTo("null");
        assertThat(latest.versionId()).isNotBlank().isNotEqualTo("null").isNotEqualTo(original.versionId());
        assertThatThrownBy(() -> client.putObject(r -> r.bucket(bucket).key(key), RequestBody.fromString("denied")))
                .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(403));
        assertThatThrownBy(() -> client.deleteObject(r -> r.bucket(bucket).key(key)))
                .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(403));
        var route = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, output.provider(),
                output.root(), output.endpoint(), output.region(), credentials, output.routingOptions());
        var revision = route.exactRevision("retirement-probe", original.versionId(), "retire".length());
        try (var provider = ObjectStoreProviders.openExplicit(route.profile())) {
            var evidence = provider.accessor(route.profile()).reclaimRevisionWithEvidence(
                    route, revision, Sha256Digests.sha256Hex("retire"));
            assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(evidence.revision()).isEqualTo(revision);
            var preserved = storage.objects().getObjectAsBytes(r -> r.bucket(bucket).key(key));
            assertThat(preserved.response().versionId()).isEqualTo(latest.versionId());
            assertThat(preserved.asUtf8String()).isEqualTo("preserve");
            return JsonMapperFactory.shared().writeValueAsBytes(Map.of(
                    "absence", evidence, "preserved", latest.versionId(), "putDenied", 403, "keyDeleteDenied", 403));
        }
    }

    private static final class Retirement {
        private final String credential;
        private final byte[] proof;

        private Retirement(String credential, byte[] proof) {
            this.credential = credential;
            this.proof = proof;
        }
    }

    private static NativeIndexDeploymentInputs.OutputSettings createCatalog(
            IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        String endpoint = storage.sourceProfile().endpoint();
        String bucket = "s3://" + storage.sourceBucket();
        declareManagedCatalog(processes, storage, "index_store", "warehouse");
        return new NativeIndexDeploymentInputs.OutputSettings(ProcessSecurityAuthority.TENANT,
                bucket + "/" + PREFIX, StorageType.S3, endpoint, "us-east-1", Map.of("path-style-access", "true"),
                processes.catalogBinding("index_store").toByteArray(), MAX_BYTES, MAX_BYTES);
    }

    /** These originals require a real writeable table and a separate output root; neither is a JDBC catalog. */
    static void createSourceCatalog(IndependentLocalProcesses processes, IndependentStageStorage storage) throws Exception {
        declareManagedCatalog(processes, storage, "spec_catalog", "native-index-source");
        processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS);
    }

    private static void declareManagedCatalog(IndependentLocalProcesses processes, IndependentStageStorage storage,
            String catalog, String root) throws Exception {
        if (!java.util.Set.of("spec_catalog", "index_store").contains(catalog)) throw new IllegalArgumentException("Not an index fixture catalog");
        var keys = storage.credentials().resolveCredentials();
        var endpoint = URI.create(storage.sourceProfile().endpoint());
        if (!"https".equalsIgnoreCase(endpoint.getScheme())) throw new IllegalStateException("Expected original TLS object store");
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE CATALOG " + catalog + " WITH ('connector'='iceberg','type'='meta',"
                    + "'warehouse'=" + literal("s3://" + ("spec_catalog".equals(catalog)?storage.managedBucket():storage.sourceBucket()) + "/" + root)
                    + ",'native.storage.s3.endpoint'=" + literal(endpoint.toString())
                    + ",'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                    + "'native.storage.s3.tls-enabled'='true','native.storage.s3.access-key'=" + literal(keys.accessKeyId())
                    + ",'native.storage.s3.secret-key'=" + literal(keys.secretAccessKey()) + ")");
        }
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    Roles sign(Path root, LocalRuntimeArtifacts artifacts, String id, byte[] inventory,java.util.Optional<ProcessSecurityAuthority.IndexProvision> provision) throws Exception {
        if(retirement.isPresent()!=provision.isPresent())throw new IllegalStateException("Measured reclamation must use its original bootstrapped release signer");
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
        var coordinatorOnly = retirement.isEmpty() ? List.<String>of()
                : signRetirement(provision.orElseThrow(), artifacts, source, inventory);
        return new Roles(root, artifacts.roleArtifact("coordinator"), List.copyOf(args), output, read, coordinatorOnly);
    }

    private List<String> signRetirement(ProcessSecurityAuthority.IndexProvision provision, LocalRuntimeArtifacts artifacts, String source, byte[] inventory)
            throws Exception {
        Path owner = provision.signer().key().getParent();
        if(!output.geometry().root().equals(provision.root()))throw new IllegalStateException("Measured storage must match original signed namespace");
        var measured = Files.write(owner.resolve("retirement-proof.json"), retirement.orElseThrow().proof);
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.native-index.retirement-configuration.v1");
        Sha256Digests.updateUtf8Frame(digest, output.geometry().sha256());
        Sha256Digests.updateUtf8Frame(digest, RETIREMENT_REF);
        var args = new ArrayList<>(LocalReleaseEvidence.NATIVE_INDEX_RETIREMENT.signedArguments(provision.signer(), artifacts, source,
                role -> "NATIVE_INDEX:EXACT_RETIREMENT_V1:" + HexFormat.of().formatHex(digest.digest()),
                Map.of(TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT, measured), inventory));
        var settings = new NativeIndexDeploymentInputs.Settings(output.tenant(), output.root(), output.provider(),
                output.endpoint(), output.region(), output.routingOptions(), output.catalogBinding(),
                output.readBytes(), output.writeBytes(), RETIREMENT_REF);
        var file = Files.write(owner.resolve("retirement-settings.json"),
                JsonMapperFactory.shared().writeValueAsBytes(settings));
        args.addAll(List.of("--native-index-retirement-settings", file.toString(),"--native-index-retirement-meta-delegate",provision.grant().toString()));
        return List.copyOf(args);
    }

    record Roles(Path root, Path coordinator, List<String> arguments, NativeIndexDeploymentInputs.OutputSettings output,
            NativeIndexDeploymentInputs.Settings read, List<String> coordinatorOnly) {
        void installDelegate(ProcessMetaAuthority meta,ProcessSecurityAuthority.IndexProvision p)throws Exception{
            var proof=org.pangrova.server.bootstrap.VerifiedRoleDeployment.verifiedNativeIndexRetirement(p.signer().key(),p.signer().deployment(),coordinator);
            var d=Sha256Digests.sha256();Sha256Digests.updateUtf8Frame(d,"pangrova.native-index.retirement-configuration.v1");
            Sha256Digests.updateUtf8Frame(d,output.geometry().sha256());Sha256Digests.updateUtf8Frame(d,RETIREMENT_REF);
            var configuration=HexFormat.of().formatHex(d.digest());
            var delegate=meta.retirementDelegate(p.coordinator(),configuration,proof.nativeIndexRetirementPayload(configuration),proof.nativeIndexRetirementSignature(configuration));
            var delivery=Files.createTempFile(p.grant().getParent(),"retirement-grant-", ".json");
            Files.write(delivery,JsonMapperFactory.shared().writeValueAsBytes(delegate));
            Files.move(delivery,p.grant(),java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        }
        List<String> workerArguments() throws Exception {
            var args = new ArrayList<>(arguments);
            for (var role : List.of("output", "read")) {
                args.addAll(List.of("--native-index-" + role + "-coordinator-artifact", coordinator.toString()));
            }
            return settings(args, "worker", output, read);
        }

        List<String> coordinatorArguments(WorkerRegistrationRequest live) throws Exception {
            var args = new ArrayList<>(arguments);
            args.addAll(coordinatorOnly);
            return settings(args, "coordinator",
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
