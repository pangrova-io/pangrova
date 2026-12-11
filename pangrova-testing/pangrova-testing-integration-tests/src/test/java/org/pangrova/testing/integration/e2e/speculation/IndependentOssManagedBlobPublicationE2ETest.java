package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Separate actual OSS-linked native runner, never a public managed Blob or cloud qualification. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentOssManagedBlobPublicationE2ETest extends ContainerTestBase {
    private static final String BUCKET = "original-blob";
    private static final String CATALOG = ManagedBlobQualificationMain.CATALOG;

    @Test
    void privateInitialOssBlobActualNativeProducerObserverAndOriginalCas(@TempDir Path workspace) throws Exception {
        qualify(workspace, false);
    }

    @Test
    void privateOriginalOssAppendActualNativeProducerObserverAndRetainedHistory(@TempDir Path workspace)
            throws Exception {
        qualify(workspace, true);
    }

    private static void qualify(Path workspace, boolean append) throws Exception {
        try (var ca = new TestTlsAuthority(workspace);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("original-blob", "localhost", false)), bytes -> {
                            var checksum = new CRC64();
                            checksum.update(bytes, 0, bytes.length);
                            return checksum.getValue();
                        }, Md5Utils::md5AsBase64);
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.allowCatalog(CATALOG, "default");
            var directory = processes.enableOriginalOssBlobQualification(ca.root());
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance',"
                        + "'warehouse'='oss://" + BUCKET + "/warehouse','native.storage.oss.endpoint'='"
                        + wire.endpoint() + "','native.storage.oss.region'='cn-hangzhou',"
                        + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                        + "'native.storage.oss.access-key'='fixture-access',"
                        + "'native.storage.oss.secret-key'='fixture-secret',"
                        + "'native.storage.oss.sse-type'='AES256')", ResultProtocol.GRPC_TLS);
                processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", ResultProtocol.GRPC_TLS);
                var input = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                        ProcessSecurityAuthority.TENANT, true, append);
                var staging = directory.resolve("input.staging");
                JsonMapperFactory.shared().writeValue(staging.toFile(), input);
                Files.move(staging, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                var receipt = directory.resolve("receipt.json");
                await("original OSS Blob Native producer, independent observation and original CAS")
                        .atMost(Duration.ofMinutes(9)).until(() -> Files.isRegularFile(receipt));
                if (append) {
                    var generations = JsonMapperFactory.shared().readValue(receipt.toFile(),
                            ManagedBlobQualificationMain.OssGenerations.class);
                    verifyOriginal(processes.metadataDataSource(), generations.initial(), wire, 1);
                    verifyOriginal(processes.metadataDataSource(), generations.appended(), wire, 2);
                    verifyInherited(processes.metadataDataSource(), generations);
                } else {
                    var initial = JsonMapperFactory.shared().readValue(receipt.toFile(),
                            ManagedBlobQualificationMain.InitialOss.class);
                    verifyOriginal(processes.metadataDataSource(), initial, wire, 1);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original OSS Blob diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyOriginal(DataSource db, ManagedBlobQualificationMain.InitialOss initial,
            OssVersionedObjectFixture wire, long version) throws Exception {
        var committed = new JdbcWriteCommitJournal(db).getEntry(initial.executionId()).orElseThrow();
        assertThat(committed.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(committed.publication().publishedVersion()).isEqualTo(version);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.state,p.published_version,p.row_count,b.member_count,b.candidate_observation_bytes,
                    s.candidate_observation_sha256,producer.worker_endpoint AS producer,
                    observer.worker_endpoint AS observer,producer.state AS producer_state,
                    observer.state AS observer_state,observer.response_sha256
                FROM managed_source_publications p JOIN managed_lance_blob_stages b USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations producer ON producer.invocation_id=b.invocation_id
                JOIN managed_source_prepare_invocations observer
                    ON observer.invocation_id=b.candidate_observer_invocation_id
                WHERE p.fingerprint=?
                """)) {
            query.setString(1, initial.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("state")).isEqualTo("ACCEPTED");
                assertThat(row.getLong("published_version")).isEqualTo(version);
                assertThat(row.getLong("row_count")).isEqualTo(version);
                assertThat(row.getString("producer_state")).isEqualTo("DRAINED");
                assertThat(row.getString("observer_state")).isEqualTo("DRAINED");
                assertThat(row.getString("observer")).isNotEqualTo(row.getString("producer"));
                byte[] observed = row.getBytes("candidate_observation_bytes");
                assertThat(row.getBytes("response_sha256")).isEqualTo(Sha256Digests.sha256().digest(observed));
                assertThat(row.getBytes("candidate_observation_sha256"))
                        .isEqualTo(Sha256Digests.sha256().digest(observed));
                var result = LanceBlobCandidateObserveResult.parseFrom(observed);
                assertThat(result.getSdkJoined()).isTrue();
                assertThat(result.getRows()).isEqualTo(version);
                assertThat(verifyMembers(db, initial.fingerprint(), wire)).isEqualTo(row.getInt("member_count"));
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void verifyInherited(DataSource db, ManagedBlobQualificationMain.OssGenerations generations)
            throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.inherited_membership,s.data_count,
                       (SELECT count(*) FROM managed_source_exact_closure_members old
                        JOIN managed_source_exact_closure_members current
                            ON current.fingerprint=p.fingerprint AND current.relative_path=old.relative_path
                            AND current.receipt_fingerprint=old.receipt_fingerprint
                        WHERE old.fingerprint=p.inherited_membership) AS inherited,
                       (SELECT count(*) FROM managed_source_exact_closure_members old
                        WHERE old.fingerprint=p.inherited_membership) AS original
                FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint)
                WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, generations.appended().fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("inherited_membership")).isEqualTo(generations.initial().fingerprint());
                assertThat(row.getLong("original")).isPositive();
                assertThat(row.getLong("inherited")).isEqualTo(row.getLong("original"));
                assertThat(row.getLong("data_count")).isGreaterThan(row.getLong("original"));
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static int verifyMembers(
            DataSource db, String fingerprint, OssVersionedObjectFixture wire) throws Exception {
        int count = 0;
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT provider,object_key,version_id,bytes,sha256,state FROM managed_lance_blob_stage_members
                WHERE fingerprint=? ORDER BY ordinal
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    assertThat(row.getString("provider")).isEqualTo("OSS");
                    assertThat(row.getString("state")).isEqualTo("VERIFIED");
                    String path = "/" + BUCKET + "/" + row.getString("object_key");
                    String version = row.getString("version_id");
                    var stored = wire.historicalObject(path, version).orElseThrow();
                    assertThat(stored.bytes()).isEqualTo(row.getLong("bytes"));
                    assertThat(stored.sha256()).isEqualTo(HexFormat.of().formatHex(row.getBytes("sha256")));
                    var calls = wire.requests().stream().filter(call -> call.path().equals(path)).toList();
                    assertThat(calls.stream().filter(call -> call.method().equals("PUT"))).hasSize(1);
                    assertThat(calls.stream().filter(call -> call.method().equals("HEAD")
                            && ("versionId=" + version).equals(call.query())).count()).isGreaterThanOrEqualTo(2);
                    assertThat(calls.stream().anyMatch(call -> call.method().equals("GET")
                            && ("versionId=" + version).equals(call.query()) && call.bytes() > 0)).isTrue();
                    count++;
                }
            }
        }
        assertThat(count).isGreaterThanOrEqualTo(3);
        return count;
    }
}
