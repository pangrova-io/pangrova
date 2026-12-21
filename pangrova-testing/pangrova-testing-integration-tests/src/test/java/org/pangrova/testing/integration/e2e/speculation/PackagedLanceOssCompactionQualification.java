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
            if (mutation || scalar) {
                processes.allowCatalog("lance_physical", "default");
                processes.enableOrdinaryWriteReceipts();
            }
            if (scalar) reader.observe(processes);
            processes.startCoordinatorAndFirstWorker();
            processes.startSecondWorker();
            try {
                var input = OrdinaryPublicationNativeQualification.writeCompactionInput(
                        processes.metadataDataSource(), root, ca, wire, ProcessSecurityAuthority.TENANT,
                        processes.authenticatedFixtureActor().principal(), scalar);
                if (scalar) {
                    OssScalarIndexQualification.verify(root, processes, input, ca, wire, reader);
                    verifyHistoricalVersions(input, wire);
                    OrdinaryPublicationNativeQualification.reopenHistoricalCompactionInput(
                            processes.metadataDataSource(), root, ca, wire.endpoint(), input, true);
                    return;
                }
                if (mutation) {
                    stableMutation(root, processes, input, ca, wire, deleteOnly);
                    return;
                }
                var reports = observedInput(root, input);
                var ports = processes.restartWithLanceCompaction("lake", reports,
                        LanceIndexedCompactionFixtureManifest.Cohort.ORDINARY_OSS);
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                var first = processes.query("COMPACT lake.db.docs", ResultProtocol.GRPC_TLS);
                var terminal = acceptedRun(processes.metadataDataSource(), input.current().version() + 1, ports);
                assertThat(first.output()).contains(terminal.toString());
                var status = processes.query("CALL lake.system.compaction_status('db.docs','" + terminal + "')",
                        ResultProtocol.GRPC_TLS);
                assertThat(status.output()).contains(terminal.toString(), "SUCCEEDED");
                var next = processes.executeSql("COMPACT lake.db.docs", ResultProtocol.GRPC_TLS);
                verifySuccessorRun(processes, terminal, input.current().version() + 1, ports, next);
                verifyHistoricalVersions(input, wire);
                OrdinaryPublicationNativeQualification.reopenHistoricalCompactionInput(
                        processes.metadataDataSource(), root, ca, wire.endpoint(), input);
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
            OrdinaryPublicationNativeQualification.CompactionInput input, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, boolean deleteOnly) throws Exception {
        var db = processes.metadataDataSource();
        long initial = input.current().version();
        var before = OrdinaryPublicationNativeQualification.ossStableRows(db, root.resolve("target-before"), ca,
                wire.endpoint(), input, initial, input.rows().size());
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
            stableDeletion(root, processes, input, ca, wire, delete);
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
                var changed = OrdinaryPublicationNativeQualification.ossStableRows(db, root.resolve("target-update"),
                        ca, wire.endpoint(), input, initial + 1, before.size());
                var expected = new java.util.TreeMap<>(before);
                expected.replaceAll((row, value) -> value == 31 ? 1031 : value);
                assertThat(changed).isEqualTo(expected);
                sql.execute("MERGE INTO lake.db.docs t USING " + changes + " s ON t.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET id = s.replacement "
                        + "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.replacement)");
                var merged = OrdinaryPublicationNativeQualification.ossStableRows(db, root.resolve("target-merge"),
                        ca, wire.endpoint(), input, initial + 2, before.size() + 1L);
                expected.replaceAll((row, value) -> value == 401 ? 1401 : value);
                expected.put(java.util.Collections.max(before.keySet()) + 1, 1900);
                assertThat(merged).isEqualTo(expected);
                requireOrdinaryMutationChain(db, input);
            }
        }
        verifyHistoricalVersions(input, wire);
        OrdinaryPublicationNativeQualification.reopenHistoricalCompactionInput(db, root, ca, wire.endpoint(), input);
    }

    private static void stableDeletion(Path root, IndependentLocalProcesses processes,
            OrdinaryPublicationNativeQualification.CompactionInput input, TestTlsAuthority ca,
            OssVersionedObjectFixture wire, String delete) throws Exception {
        var db = processes.metadataDataSource();
        assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
        long version = input.current().version() + 1;
        wire.clearRequests();
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute(delete);
            assertThat(OrdinaryPublicationNativeQualification.ossStableRows(db, root.resolve("deleted"), ca,
                    wire.endpoint(), input, version, 0)).isEmpty();
            sql.execute(delete);
            assertThat(OrdinaryPublicationNativeQualification.ossStableRows(db, root.resolve("unchanged"), ca,
                    wire.endpoint(), input, version, 0)).isEmpty();
        }
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.published_version, p.inherited_membership, s.data_count, i.operation
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_seals s USING (fingerprint)
                JOIN managed_source_mutation_preparations m USING (fingerprint)
                JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
                WHERE p.tenant_id=? AND p.table_id=? AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                    AND p.state='ACCEPTED' AND p.published_version>=?
                """)) {
            query.setString(1, input.current().tenant());
            query.setString(2, input.current().tableId());
            query.setString(3, input.current().datasetUri());
            query.setString(4, input.current().exactRevisionScopeSha256());
            query.setLong(5, version);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(version);
                assertThat(rows.getString(2)).isEqualTo(input.current().membershipId());
                assertThat(rows.getLong(3)).isZero();
                assertThat(rows.getString(4)).isEqualTo("DELETE_ROWS");
                assertThat(rows.next()).isFalse();
            }
        }
        verifyHistoricalVersions(input, wire);
        OrdinaryPublicationNativeQualification.reopenHistoricalCompactionInput(db, root, ca, wire.endpoint(), input);
    }

    /** The two accepted OSS generations preserve their actual ordinary parent and never invent index retirement. */
    private static void requireOrdinaryMutationChain(DataSource db,
            OrdinaryPublicationNativeQualification.CompactionInput input) throws java.sql.SQLException {
        var parent = input.current();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT p.published_version,p.fingerprint,p.inherited_membership,s.data_count,
                       (SELECT count(*) FROM managed_source_exact_closure_members m
                        JOIN managed_source_exact_closure_receipts r
                          ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                        WHERE m.fingerprint=p.fingerprint AND m.relative_path LIKE 'data/%.lance'
                          AND r.provider='OSS' AND r.scope_sha256=p.exact_revision_scope_sha256) AS exact_data,
                       EXISTS (SELECT 1 FROM managed_lance_btree_invalidations v
                               WHERE v.invalidated_membership=p.fingerprint) AS invalidated
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint
                    AND o.ordinary_publication_fingerprint=p.fingerprint
                WHERE p.tenant_id=? AND p.table_id=? AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                    AND p.state='ACCEPTED' AND p.published_version BETWEEN ? AND ?
                ORDER BY p.published_version
                """)) {
            query.setString(1, parent.tenant());
            query.setString(2, parent.tableId());
            query.setString(3, parent.datasetUri());
            query.setString(4, parent.exactRevisionScopeSha256());
            query.setLong(5, parent.version() + 1);
            query.setLong(6, parent.version() + 2);
            try (var rows = query.executeQuery()) {
                String expectedParent = parent.membershipId();
                for (long version = parent.version() + 1; version <= parent.version() + 2; version++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong("published_version")).isEqualTo(version);
                    assertThat(rows.getString("inherited_membership")).isEqualTo(expectedParent);
                    assertThat(rows.getLong("exact_data")).isPositive().isEqualTo(rows.getLong("data_count"));
                    assertThat(rows.getBoolean("invalidated")).isFalse();
                    expectedParent = rows.getString("fingerprint");
                }
                assertThat(rows.next()).isFalse();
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

    private static void verifySuccessorRun(IndependentLocalProcesses processes, UUID first, long firstVersion,
            IndependentLocalProcesses.CompactionPorts ports, IndependentLocalProcesses.CliOutcome command) throws Exception {
        var database = processes.metadataDataSource();
        UUID runId;
        String state;
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT next.run_id, next.state, next.version_after, first.version_after AS first_version,
                       next.details->>'lance_no_rewrite_source' AS no_rewrite_source,
                       first.details->>'lance_compaction_membership' AS first_membership,
                       next.details->>'lance_no_rewrite_plan' AS no_rewrite_plan
                FROM table_control_maintenance_run first
                JOIN table_control_maintenance_run next ON next.table_id=first.table_id
                    AND next.version_before=first.version_after AND next.run_id<>first.run_id
                    AND next.details->>'maintenance_tenant'=first.details->>'maintenance_tenant'
                WHERE first.run_id=? AND next.operation='COMPACT' AND next.state IN ('SUCCEEDED','SKIPPED')
                """)) {
            query.setObject(1, first);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                runId = row.getObject("run_id", UUID.class);
                state = row.getString("state");
                if ("SKIPPED".equals(state)) {
                    assertThat(row.getString("version_after")).isEqualTo(row.getString("first_version"));
                    assertThat(row.getString("no_rewrite_source")).isEqualTo(row.getString("first_membership"));
                    assertThat(row.getString("no_rewrite_plan")).matches("[0-9a-f]{64}");
                }
                assertThat(row.next()).isFalse();
            }
        }
        var disposition = "SKIPPED".equals(state) ? ResultDisposition.NONE : ResultDisposition.STREAM;
        var receipt = processes.requireSuccessfulExecution(command, disposition, ResultProtocol.GRPC_TLS);
        if ("SUCCEEDED".equals(state)) {
            assertThat(receipt.output()).contains(runId.toString());
            assertThat(acceptedRun(database, firstVersion + 1, ports)).isEqualTo(runId);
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
