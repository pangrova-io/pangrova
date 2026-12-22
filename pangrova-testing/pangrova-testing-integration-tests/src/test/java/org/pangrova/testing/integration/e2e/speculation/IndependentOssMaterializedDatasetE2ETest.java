package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Isolated OSS-linked Release Worker qualification: real Native execution,
 * official SDK signatures, versioned HTTPS fixture and PostgreSQL authority.
 * This test is not a public OSS source or cloud qualification.
 */
@E2ETest
@Tag("native-runtime-owner")
class IndependentOssMaterializedDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String BUCKET = "training-fixture";
    private static final String WAREHOUSE = "oss://" + BUCKET + "/warehouse";
    private static final String ROOT = WAREHOUSE + "/dataset-artifacts";
    private static final String DESTINATION = MaterializedDatasetQualificationMain.OSS_DESTINATION;
    private static final String FIRST = MaterializedDatasetQualificationMain.FIRST;
    private static final String SECOND = MaterializedDatasetQualificationMain.SECOND;

    @Test
    void isolatedRetainedSourceVectorExportsToExactOssAndReadsOriginalThroughFlight(@TempDir Path workspace)
            throws Exception {
        try (var ca = new TestTlsAuthority(workspace);
                var wire = OssVersionedObjectFixture.nativeArtifacts(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("dataset-oss", "localhost", false)),
                        IndependentOssMaterializedDatasetE2ETest::crc64, Md5Utils::md5AsBase64);
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            Path directory = processes.enableOssMaterializedDatasetQualification(ROOT, ca.root());
            try {
                processes.allowCatalog(DESTINATION, "default");
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                declareDestination(processes, wire);
                processes.command("CREATE TABLE " + FIRST + " (id BIGINT)", FLIGHT);
                processes.command("CREATE TABLE " + SECOND + " (id BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + FIRST + " VALUES (10), (20)", FLIGHT);
                processes.command("INSERT INTO " + SECOND + " VALUES (30), (40)", FLIGHT);
                long first = IndependentMaterializedDatasetE2ETest.snapshot(processes, FIRST);
                long second = IndependentMaterializedDatasetE2ETest.snapshot(processes, SECOND);
                processes.command("INSERT INTO " + FIRST + " VALUES (99)", FLIGHT);
                processes.command("INSERT INTO " + SECOND + " VALUES (999)", FLIGHT);

                MaterializedDatasetQualificationMain.write(directory.resolve("input.json"),
                        new MaterializedDatasetQualificationMain.Input(processes.authenticatedFixtureActor(),
                                ProcessSecurityAuthority.TENANT, first, second, DESTINATION));
                var publication = awaitPublication(directory);
                var outputs = originals(processes, publication, wire);
                replaceCurrent(ca, wire, outputs);
                Files.createFile(directory.resolve("publication.observed"));

                var full = IndependentMaterializedDatasetE2ETest.consume(processes, directory, "full", true);
                assertThat(full.manifest()).isEqualTo(publication.manifest());
                assertThat(full.rows()).containsExactlyInAnyOrder(10L, 20L, 30L, 40L);
                var range = IndependentMaterializedDatasetE2ETest.consume(processes, directory, "range", true);
                assertThat(range.manifest()).isEqualTo(full.manifest());
                assertThat(range.rows()).containsExactlyElementsOf(full.rows().subList(1, 3));
                var closed = IndependentMaterializedDatasetE2ETest.consume(processes, directory, "close", false);
                assertThat(closed.manifest()).isEqualTo(full.manifest());
                assertThat(closed.rows()).isEmpty();
                await("real materialized generation and reader drain").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                        .until(() -> Files.isRegularFile(directory.resolve("complete")));
                // The actual ordered Native read requests name only immutable published versions.
                var nativeReads = wire.requests().stream()
                        .filter(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                                && "GET".equals(request.method())).toList();
                assertThat(nativeReads).isNotEmpty().allSatisfy(request ->
                        assertThat(outputs).anySatisfy(output -> {
                            assertThat(request.path()).isEqualTo(output.path());
                            assertThat(request.query()).isEqualTo("versionId=" + output.version());
                            assertThat(request.bytes()).isPositive();
                        }));
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                assertThat(api.request("GET", "/v1/training-datasets/" + DESTINATION
                        + "/default/" + MaterializedDatasetQualificationMain.DATASET + "/versions/1", null)
                        .statusCode()).isBetween(400, 599);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("OSS Dataset diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void declareDestination(IndependentLocalProcesses processes, OssVersionedObjectFixture wire)
            throws Exception {
        processes.command("CREATE CATALOG " + DESTINATION + " WITH ('connector'='lance',"
                + "'warehouse'='" + WAREHOUSE + "','native.storage.oss.endpoint'='" + wire.endpoint() + "',"
                + "'native.storage.oss.region'='cn-hangzhou','native.storage.oss.path-style-access'='true',"
                + "'native.storage.oss.tls-enabled'='true','native.storage.oss.access-key'='fixture-access',"
                + "'native.storage.oss.secret-key'='fixture-secret')", FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS " + DESTINATION + ".default", FLIGHT);
    }

    private static MaterializedDatasetQualificationMain.Publication awaitPublication(Path directory)
            throws Exception {
        Path receipt = directory.resolve("published.json");
        await("actual OSS Native ordered generation").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(receipt));
        var publication = JsonMapperFactory.shared().readValue(receipt.toFile(),
                MaterializedDatasetQualificationMain.Publication.class);
        assertThat(publication.rows()).isEqualTo(4);
        return publication;
    }

    private record Output(String path, String key, String version) {}

    private static List<Output> originals(IndependentLocalProcesses processes,
            MaterializedDatasetQualificationMain.Publication publication, OssVersionedObjectFixture wire)
            throws Exception {
        List<Output> outputs = new ArrayList<>();
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT o.opaque_uri,o.exact_revision_key,o.exact_revision_version,o.size_bytes,
                            o.checksum_sha256,o.exact_revision_provider,o.s3_version_id
                        FROM training_dataset_lifecycle d
                        JOIN artifact_build_outputs o USING(tenant_id,job_id)
                        WHERE d.tenant_id=? AND d.catalog_name=? AND d.dataset_name=? AND d.version=1
                            AND d.manifest_sha256=? AND d.state='PUBLISHED'
                            AND o.object_role='TABULAR_DATA'
                        ORDER BY o.page_id,o.object_ordinal
                        """)) {
            statement.setString(1, ProcessSecurityAuthority.TENANT);
            statement.setString(2, DESTINATION);
            statement.setString(3, MaterializedDatasetQualificationMain.DATASET);
            statement.setString(4, publication.manifest());
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    String key = rows.getString(2);
                    String version = rows.getString(3);
                    String path = "/" + BUCKET + "/" + key;
                    assertThat(rows.getString(1)).isEqualTo("oss://" + BUCKET + "/" + key);
                    assertThat(rows.getString(6)).isEqualTo("OSS");
                    assertThat(rows.getString(7)).isNull();
                    assertThat(wire.historicalObject(path, version)).contains(
                            new OssVersionedObjectFixture.StoredObject(Math.toIntExact(rows.getLong(4)),
                                    rows.getString(5)));
                    outputs.add(new Output(path, key, version));
                }
            }
        }
        assertThat(outputs).isNotEmpty();
        assertThat(wire.requests().stream().filter(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                && "PUT".equals(request.method()))).hasSize(outputs.size());
        return List.copyOf(outputs);
    }

    private static void replaceCurrent(TestTlsAuthority ca, OssVersionedObjectFixture wire, List<Output> outputs)
            throws Exception {
        try (var provider = new OssObjectStoreAccessorProvider(
                new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture-access", "fixture-secret"),
                TestHttpsEndpoint.trustContext(ca.root()))) {
            var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.OSS,
                    WAREHOUSE, wire.endpoint(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var accessor = provider.accessor(location.profile());
            for (var output : outputs) {
                assertThat(output.key()).startsWith(location.baseKey() + "/");
                String relative = output.key().substring(location.baseKey().length() + 1);
                var replacement = accessor.put(location, relative, new ByteArrayInputStream(new byte[]{9}), 1, null);
                assertThat(replacement.immutableVersionId()).isNotEqualTo(output.version());
                assertThat(wire.historicalObject(output.path(), output.version())).isPresent();
            }
        }
    }

    private static long crc64(byte[] bytes) {
        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }
}
