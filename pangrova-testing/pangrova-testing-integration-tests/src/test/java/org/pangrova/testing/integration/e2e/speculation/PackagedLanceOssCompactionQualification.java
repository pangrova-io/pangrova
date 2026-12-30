package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.pangrova.common.enums.ResultDisposition;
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

import org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation;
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
        boolean scalar = "oss-index".equals(args[2]);
        try (var ca = new TestTlsAuthority(root);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("lance-oss-compact", "localhost", false)), bytes -> {
                            var checksum = new CRC64();
                            checksum.update(bytes, 0, bytes.length);
                            return checksum.getValue();
                        }, Md5Utils::md5AsBase64);
                var reader = scalar ? new OssScalarIndexQualification.Reader() : null;
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            Files.copy(ca.root(), caFile);
            Path trustStore = root.resolve("fixture-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trustStore, caFile, "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(caFile, trustStore);
            processes.allowCatalog("lake", "db");
            boolean deleteOnly = "oss-stable-delete".equals(args[2]);
            boolean mutation = deleteOnly || "oss-stable-mutation".equals(args[2]);
            if (mutation || scalar) processes.allowCatalog("lance_physical", "default");
            processes.enableOrdinaryWriteReceipts();
            if (scalar) reader.observe(processes);
            processes.startCoordinatorAndFirstWorker();
            processes.startSecondWorker();
            processes.enrollOrdinaryWorkers();
            try {
                var versions = PublishedOssVersions.create(processes, ca, wire, scalar, root);
                var input = versions.input();
                if (scalar) {
                    OssScalarIndexQualification.verify(root, processes, input, ca, wire, reader);
                    verifyHistoricalVersions(input, wire);
                    versions.verifyHistory(root.resolve("historical"));
                    return;
                }
                if (mutation) {
                    stableMutation(root, processes, versions, ca, wire, deleteOnly);
                    return;
                }
                var reports = observedInput(root, input);
                var ports = processes.restartWithLanceCompaction("lake", reports,
                        LanceIndexedCompactionFixtureManifest.Cohort.ORDINARY_OSS);
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                var first = processes.query("COMPACT lake.db.docs", ResultProtocol.GRPC_TLS);
                var terminal = acceptedRun(versions, input.current().version() + 1, ports);
                assertThat(first.output()).contains(terminal.toString());
                var status = processes.query("CALL lake.system.compaction_status('db.docs','" + terminal + "')",
                        ResultProtocol.GRPC_TLS);
                assertThat(status.output()).contains(terminal.toString(), "SUCCEEDED");
                var next = processes.executeSql("COMPACT lake.db.docs", ResultProtocol.GRPC_TLS);
                verifySuccessorRun(processes, versions, terminal, input.current().version() + 1, ports, next);
                verifyHistoricalVersions(input, wire);
                versions.verifyHistory(root.resolve("historical"));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                String operation = scalar ? "OSS scalar index" : mutation ? "OSS stable mutation" : "OSS COMPACT";
                failure.addSuppressed(new IllegalStateException(operation + " diagnostics: "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void stableMutation(Path root, IndependentLocalProcesses processes,
            PublishedOssVersions versions, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, boolean deleteOnly) throws Exception {
        var input = versions.input();
        long initial = input.current().version();
        var before = versions.stableRows(root.resolve("target-before"), initial, input.rows().size());
        assertThat(before.values()).containsExactlyInAnyOrderElementsOf(input.rows());
        String update = "UPDATE lake.db.docs SET id = id + 1000 WHERE id = 31";
        assertThat(processes.executeSql(update, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        var readReport = root.resolve("target-read.json");
        var writeReport = root.resolve("target-write.json");
        JsonMapperFactory.shared().writeValue(readReport.toFile(), Map.of("testOnly", true,
                "originalMembership", input.current().membershipId(), "observedRows", before.size()));
        JsonMapperFactory.shared().writeValue(writeReport.toFile(), Map.of("testOnly", true,
                "originalMembership", input.original().membershipId(), "appendedMembership",
                input.current().membershipId(), "exactObjects", input.currentData().size()));
        String delete = "DELETE FROM lake.db.docs";
        assertThat(processes.executeSql(delete, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        processes.restartWithOssStableMutation(input.current(), readReport, writeReport, deleteOnly);
        if (deleteOnly) {
            assertThat(processes.executeSql(update, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
            stableDeletion(root, processes, versions, ca, wire, delete);
            return;
        }
        assertThat(processes.executeSql(delete, ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
        assertThat(processes.executeSql("SELECT id FROM lake.db.docs", ResultProtocol.GRPC_TLS).exitCode())
                .isNotZero();
        assertThat(processes.executeSql("INSERT INTO lake.db.docs VALUES (77)", ResultProtocol.GRPC_TLS)
                .exitCode()).isNotZero();
        try (var objects = org.pangrova.testing.testkit.MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data")) {
            var endpoint = IndependentLancePartitionDatasetE2ETest.versionedBucket(objects);
            IndependentLancePartitionDatasetE2ETest.createLanceCatalog(processes, endpoint);
            String changes = "lance_physical.default.changes";
            processes.command("CREATE TABLE " + changes + " (id INTEGER, replacement INTEGER)", ResultProtocol.GRPC_TLS);
            processes.command("INSERT INTO " + changes + " VALUES (401, 1401), (900, 1900)", ResultProtocol.GRPC_TLS);
            try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                wire.clearRequests();
                sql.execute(update);
                for (var object : input.currentData()) {
                    assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                            && request.path().equals("/bucket/" + object.revision().objectKey())
                            && request.query().equals("versionId=" + object.revision().versionId()));
                }
                var changed = versions.stableRows(root.resolve("target-update"), initial + 1, before.size());
                var updateVersion = versions.current(initial + 1);
                var expected = new java.util.TreeMap<>(before);
                expected.replaceAll((row, value) -> value == 31 ? 1031 : value);
                assertThat(changed).isEqualTo(expected);
                sql.execute("MERGE INTO lake.db.docs t USING " + changes + " s ON t.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET id = s.replacement "
                        + "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.replacement)");
                var merged = versions.stableRows(root.resolve("target-merge"), initial + 2, before.size() + 1L);
                expected.replaceAll((row, value) -> value == 401 ? 1401 : value);
                expected.put(java.util.Collections.max(before.keySet()) + 1, 1900);
                assertThat(merged).isEqualTo(expected);
                requireOrdinaryMutationChain(versions.append(), updateVersion, versions.current(initial + 2));
            }
        }
        verifyHistoricalVersions(input, wire);
        versions.verifyHistory(root.resolve("historical"));
    }

    private static void stableDeletion(Path root, IndependentLocalProcesses processes,
            PublishedOssVersions versions, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, String delete) throws Exception {
        var input = versions.input();
        assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
        long version = input.current().version() + 1;
        wire.clearRequests();
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute(delete);
            assertThat(versions.stableRows(root.resolve("deleted"), version, 0)).isEmpty();
            sql.execute(delete);
            assertThat(versions.stableRows(root.resolve("unchanged"), version, 0)).isEmpty();
        }
        var deleted = versions.current(version);
        assertThat(deleted.rows()).isZero();
        assertThat(deleted.members()).isEmpty();
        assertThat(deleted.reference().membershipId()).isNotEqualTo(input.current().membershipId());
        verifyHistoricalVersions(input, wire);
        versions.verifyHistory(root.resolve("historical"));
    }

    private static void requireOrdinaryMutationChain(ProcessMetaAuthority.OriginalLance before,
            ProcessMetaAuthority.OriginalLance update, ProcessMetaAuthority.OriginalLance merge) {
        var parent = before;
        for (var next : List.of(update, merge)) {
            assertThat(next.table()).isEqualTo(parent.table());
            assertThat(next.reference().version()).isEqualTo(parent.reference().version() + 1);
            assertThat(next.reference().membershipId()).isNotEqualTo(parent.reference().membershipId());
            assertThat(next.members()).isNotEmpty().allSatisfy(receipt -> {
                assertThat(receipt.revision().provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
                assertThat(receipt.revision().scopeSha256()).isEqualTo(before.reference().exactRevisionScopeSha256());
            });
            parent = next;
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

    private static org.pangrova.table.api.maintenance.TableMaintenanceRun latest(PublishedOssVersions versions)
            throws Exception {
        var context = versions.processes().stageAuthority();
        var table = versions.append().table();
        var id = MetaMaintenanceObservation.latestCompact(
                context.meta().maintenance(context.coordinator(), table, true), table);
        return MetaMaintenanceObservation.compact(
                context.meta().maintenance(context.coordinator(), id, false), table, id);
    }

    private static UUID acceptedRun(PublishedOssVersions versions, long version,
            IndependentLocalProcesses.CompactionPorts ports) throws Exception {
        var run = latest(versions);
        var published = versions.current(version);
        assertThat(run.state().name()).isEqualTo("SUCCEEDED");
        assertThat(run.details()).containsEntry("lance_compaction_membership", published.reference().membershipId());
        assertThat(run.details().get("lance_compaction_observer_invocation")).isNotBlank();
        for (var role : List.of(LanceFinalizationRole.PRODUCER, LanceFinalizationRole.OBSERVER)) {
            var endpoint = run.details().get(LanceCompactionFinalCommand.afterPath(role));
            assertThat(URI.create(endpoint).getPort()).isEqualTo(role == LanceFinalizationRole.PRODUCER
                    ? ports.producer() : ports.observer());
        }
        return run.runId();
    }
    private static void verifySuccessorRun(IndependentLocalProcesses processes, PublishedOssVersions versions,
            UUID first, long firstVersion, IndependentLocalProcesses.CompactionPorts ports,
            IndependentLocalProcesses.CliOutcome command) throws Exception {
        var next = latest(versions);
        UUID runId = next.runId();
        assertThat(runId).isNotEqualTo(first);
        String state = next.state().name();
        assertThat(state).isIn("SUCCEEDED", "SKIPPED");
        var context = processes.stageAuthority();
        var previous = MetaMaintenanceObservation.compact(
                context.meta().maintenance(context.coordinator(), first, false), versions.append().table(), first);
        assertThat(next.versionBefore()).isEqualTo(previous.versionAfter());
        if ("SKIPPED".equals(state)) {
            assertThat(next.versionAfter()).isEqualTo(previous.versionAfter());
            assertThat(next.details().get("lance_no_rewrite_source"))
                    .isEqualTo(versions.current(firstVersion).reference().membershipId());
            assertThat(next.details().get("lance_no_rewrite_plan")).matches("[0-9a-f]{64}");
        }
        var disposition = "SKIPPED".equals(state) ? ResultDisposition.NONE : ResultDisposition.STREAM;
        var receipt = processes.requireSuccessfulExecution(command, disposition, ResultProtocol.GRPC_TLS);
        if ("SUCCEEDED".equals(state)) {
            assertThat(receipt.output()).contains(runId.toString());
            assertThat(acceptedRun(versions, firstVersion + 1, ports)).isEqualTo(runId);
        }
        assertThat(processes.query("CALL lake.system.compaction_status('db.docs','" + runId + "')",
                ResultProtocol.GRPC_TLS).output()).contains(runId.toString(), state);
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
