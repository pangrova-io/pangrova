package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.integration.catalog.PaimonIssuedWorkerIntegrationTest;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Public Paimon Dataset ownership and historical Flight rows from separately packaged roles. */
@E2ETest
class IndependentPaimonDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String DATASET = "spec_catalog.default.paimon_dataset";
    private static final String VERSIONS = "/v1/training-datasets/spec_catalog/default/paimon_dataset/versions/";
    private static final String API = VERSIONS + "1";
    private static final String SOURCE = "lake.db.docs";

    @TempDir Path drafts;

    @Test
    void publishedDatasetHoldsExactOriginalRowsUntilRetirementAndRechecksSourceAccess() throws Exception {
        try (var minio = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            minio.start();
            var endpoint = URI.create("http://" + minio.getHost() + ":" + minio.getMappedPort(9000));
            try (var objects = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("minioadmin", "minioadmin"))).build()) {
                objects.createBucket(r -> r.bucket("fixture-bucket"));
                objects.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                        v.status(BucketVersioningStatus.ENABLED)));
            }
            try {
                processes.allowCatalog("lake", "db");
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.command("CREATE CATALOG lake WITH ('connector'='paimon','metastore'='pangrova',"
                        + "'warehouse'='s3://fixture-bucket/warehouse','native.storage.s3.endpoint'='" + endpoint + "',"
                        + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                        + "'native.storage.s3.tls-enabled'='false','native.storage.s3.access-key'='minioadmin',"
                        + "'native.storage.s3.secret-key'='minioadmin')", FLIGHT);
                var db = processes.metadataDataSource();
                var deployed = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake").orElseThrow();
                var catalog = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", deployed.incarnationId(),
                        deployed.revision()), "paimon", deployed.properties(), deployed.allowedTenants());
                var publications = PaimonIssuedWorkerIntegrationTest.publishForSql(db, catalog,
                        ProcessSecurityAuthority.TENANT, drafts);
                var old = publications.get(0);
                var current = publications.get(1);
                var expected = old.sdkRows(db);
                assertThat(expected).containsExactly(7L);
                assertThat(current.sdkRows(db)).containsExactly(7L, 9L);
                String snapshot = Long.toString(old.publication().snapshot());
                var retention = Instant.now().plus(Duration.ofMinutes(2));
                publish(processes, 1, snapshot, retention);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                var opened = api.json("POST", API + "/open-snapshot", request);
                var result = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"),
                        ResultEndpoint.class);
                assertThat(result.protocol()).isEqualTo(FLIGHT.value());
                var actual = new ArrayList<Long>();
                try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                     var stream = client.openResult(result, opened.path("admissionDeadlineEpochMs").asLong())) {
                    assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id");
                    while (stream.next()) actual.add(((Number) stream.value(0)).longValue());
                }
                assertThat(actual).containsExactlyElementsOf(expected);
                assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + opened.path("readId").asText(), null)
                        .statusCode()).isEqualTo(204);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                var grants = new JdbcGrantStore(db);
                assertThat(grants.revokeGrants("spec_process_operator", Privilege.ALL, "lake", "*", "*")).isOne();
                var denied = api.request("POST", API + "/open-snapshot", request);
                assertThat(denied.statusCode()).as(denied.body()).isEqualTo(403);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                grants.addGrant(PrivilegeGrant.of("spec_process_operator", Privilege.ALL, "CATALOG",
                        "lake", "*", "*", null));
                var secondRetention = retention.plusSeconds(45);
                publish(processes, 2, snapshot, secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isEqualTo(2);
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                await("release only the retired Paimon Dataset owner").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(3)).untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isOne();
                var secondApi = VERSIONS + "2";
                assertThat(api.get(secondApi).path("state").asText()).isEqualTo("PUBLISHED");
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 2", FLIGHT);
                await("release the second Paimon Dataset owner").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                                assertThat(api.get(secondApi).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(secondRetention);
                assertThat(activeOwners(db, old.publication().fingerprint())).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Dataset process diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, int version, String snapshot, Instant until)
            throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, snapshot), "source_query", "SELECT id FROM " + SOURCE,
                "schema", Map.of("id", "BIGINT"), "lineage", List.of(SOURCE),
                "retention_until_epoch_ms", until.toEpochMilli(), "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION " + version + " AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION " + version, FLIGHT);
    }

    private static long activeOwners(DataSource db, String fingerprint) throws Exception {
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT count(*) FROM paimon_retained_publication_owners
                WHERE tenant_id=? AND fingerprint=? AND owner_id LIKE 'training-dataset:%' AND revoked_at IS NULL
                """)) {
            q.setString(1, ProcessSecurityAuthority.TENANT);
            q.setString(2, fingerprint);
            try (var r = q.executeQuery()) {
                assertThat(r.next()).isTrue();
                return r.getLong(1);
            }
        }
    }
}
