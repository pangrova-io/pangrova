package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.coordinator.bootstrap.LanceIndexedCompactionFixtureManifest;
import org.pangrova.testing.integration.catalog.OrdinaryPublicationNativeQualification;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Test process hosting an OSS wire fixture, a genuine writer, and the same-build packaged maintenance role. */
public final class PackagedLanceOssCompactionQualification {
    private PackagedLanceOssCompactionQualification() {}

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]).toRealPath();
        Path caFile = root.resolve("oss-test-ca.pem");
        assertThat(System.getenv("PANGROVA_NATIVE_OSS_CA_BUNDLE")).isEqualTo(caFile.toString());
        var packaged = LocalRuntimeArtifacts.fromRequiredProperties();
        assertThat(packaged.nativeSha256()).isEqualTo(args[1]);
        try (var ca = new TestTlsAuthority(root);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-oss-compact", "localhost", false)), bytes -> {
                            var checksum = new CRC64();
                            checksum.update(bytes, 0, bytes.length);
                            return checksum.getValue();
                        }, Md5Utils::md5AsBase64);
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            Files.copy(ca.root(), caFile);
            Path trustStore = root.resolve("fixture-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trustStore, caFile, "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(caFile, trustStore);
            processes.allowCatalog("lake", "db");
            processes.startCoordinatorAndFirstWorker();
            processes.startSecondWorker();
            try {
                var input = OrdinaryPublicationNativeQualification.writeCompactionInput(
                        processes.metadataDataSource(), root, ca, wire, ProcessSecurityAuthority.TENANT,
                        processes.authenticatedFixtureActor().principal());
                var reports = observedInput(root, input);
                var ports = processes.restartWithLanceCompaction("lake", reports,
                        LanceIndexedCompactionFixtureManifest.Cohort.ORDINARY_OSS);
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                processes.command("COMPACT lake.db.docs", ResultProtocol.GRPC_TLS);
                var terminal = acceptedRun(processes.metadataDataSource(), input.current().version() + 1, ports);
                var status = processes.query("CALL lake.system.compaction_status('db.docs','" + terminal + "')",
                        ResultProtocol.GRPC_TLS);
                assertThat(status.output()).contains(terminal.toString(), "SUCCEEDED");
                verifyHistoricalVersions(input, wire);
                OrdinaryPublicationNativeQualification.reopenHistoricalCompactionInput(
                        processes.metadataDataSource(), root, ca, wire.endpoint(), input);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("OSS COMPACT diagnostics: "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static Map<TrustedReleaseRole, Path> observedInput(Path root,
            OrdinaryPublicationNativeQualification.CompactionInput input) throws Exception {
        var reports = new EnumMap<TrustedReleaseRole, Path>(TrustedReleaseRole.class);
        for (var role : List.of(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER)) {
            var report = root.resolve(role.name() + ".json");
            JsonMapperFactory.shared().writeValue(report.toFile(), Map.of("testOnly", true, "bootstrapsRole", role.name(),
                    "observedInputMembership", input.current().membershipId(),
                    "observedInputVersion", input.current().version(),
                    "observedInputManifest", HexFormat.of().formatHex(input.current().manifestSha256())));
            reports.put(role, report);
        }
        return Map.copyOf(reports);
    }

    private static UUID acceptedRun(DataSource database, long version, IndependentLocalProcesses.CompactionPorts ports)
            throws Exception {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT r.run_id, p.worker_endpoint AS producer, o.worker_endpoint AS observer
                FROM managed_source_publications m
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN table_control_maintenance_run r ON r.run_id::text=m.execution_id
                    AND r.details->>'lance_compaction_membership'=m.fingerprint
                    AND r.details->>'lance_compaction_observer_invocation'=s.invocation_id
                JOIN managed_source_prepare_invocations p ON p.fingerprint=m.fingerprint
                    AND p.execution_id=m.execution_id AND p.after_path=? AND p.state='DRAINED'
                JOIN managed_source_prepare_invocations o ON o.fingerprint=m.fingerprint
                    AND o.invocation_id=s.invocation_id AND o.execution_id=m.execution_id
                    AND o.after_path=? AND o.state='DRAINED' AND o.response_sha256=s.response_sha256
                WHERE m.catalog_name='lake' AND m.schema_name='db' AND m.table_name='docs'
                    AND m.published_version=? AND m.state='ACCEPTED' AND r.state='SUCCEEDED'
                """)) {
            query.setString(1, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.PRODUCER));
            query.setString(2, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.OBSERVER));
            query.setLong(3, version);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var id = rows.getObject("run_id", UUID.class);
                assertThat(URI.create(rows.getString("producer")).getPort()).isEqualTo(ports.producer());
                assertThat(URI.create(rows.getString("observer")).getPort()).isEqualTo(ports.observer());
                assertThat(rows.next()).isFalse();
                return id;
            }
        }
    }

    private static void verifyHistoricalVersions(OrdinaryPublicationNativeQualification.CompactionInput input,
            OssVersionedObjectFixture wire) {
        for (var receipt : input.currentData()) {
            var revision = receipt.revision();
            var retained = wire.historicalObject("/bucket/" + revision.objectKey(), revision.versionId()).orElseThrow();
            assertThat(retained.bytes()).isEqualTo(revision.sizeBytes());
            assertThat(retained.sha256()).isEqualTo(receipt.sha256());
        }
    }
}
