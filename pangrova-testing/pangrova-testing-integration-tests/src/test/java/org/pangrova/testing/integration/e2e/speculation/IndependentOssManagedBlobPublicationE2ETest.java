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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A private OSS producer and public read clients against a versioned HTTPS fixture. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentOssManagedBlobPublicationE2ETest extends ContainerTestBase {
    private static final String BUCKET = "original-blob";
    private static final String CATALOG = ManagedBlobQualificationMain.CATALOG;

    @Test
    void privateInitialOssBlobActualNativeProducerObserverAndOriginalCas(@TempDir Path workspace) throws Exception {
        qualifyCurrentExtent(workspace, false, false);
    }

    @Test
    void privateOriginalOssAppendActualNativeProducerObserverAndRetainedHistory(@TempDir Path workspace)
            throws Exception {
        qualifyCurrentExtent(workspace, true, false);
    }

    @Test
    void privateOriginalOssHeldMediaUsesOriginalReadOwnerAndPublishesThirdGeneration(@TempDir Path workspace)
            throws Exception {
        qualifyCurrentExtent(workspace, true, true);
    }

    @Test
    void publishedHistoricalDatasetUsesExactOssOnPublicRestAndFlight(@TempDir Path workspace) throws Exception {
        qualify(workspace, true, true, true);
    }

    @Test
    void privateOriginalOssExtentMigrationAndSuccessorUseExactProviderVersions(@TempDir Path workspace) throws Exception {
        try (var ca = new TestTlsAuthority(workspace);
             var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                     ca.root(), ca.issue("original-blob", "localhost", false)), bytes -> {
                         var checksum = new CRC64();
                         checksum.update(bytes, 0, bytes.length);
                         return checksum.getValue();
                     }, Md5Utils::md5AsBase64);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.useHistoricalBlobRuntime();
            processes.allowCatalog(CATALOG, "default");
            processes.enableOrdinaryWriteReceipts();
            processes.enableBlobExtentFixtureWorkers();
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
                OriginalBlobAdmissionEvidence.install(processes.metadataDataSource());
                var input = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                        ProcessSecurityAuthority.TENANT, true);
                var staged = directory.resolve("input.staging");
                JsonMapperFactory.shared().writeValue(staged.toFile(), input);
                Files.move(staged, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                var legacy = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes.metadataDataSource(), legacy, wire, 1);
                var source = originalExtentFixtureSnapshot(processes.metadataDataSource(), legacy.fingerprint());
                requireOssExtentProfile(processes.metadataDataSource(), legacy.fingerprint(), null, false);
                String cohort = org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(source);
                Path report = workspace.resolve("legacy-oss-extent-parent.json");
                JsonMapperFactory.shared().writeValue(report.toFile(), java.util.Map.of("testOnly", true,
                        "legacyMembership", legacy.fingerprint(), "scope", cohort));
                processes.upgradeHistoricalOssBlobRuntime();
                prepareExtentContinuation(directory, legacy.fingerprint(), 1);
                processes.resumeHistoricalOssExtentFixture(cohort, report);
                var migrated = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes.metadataDataSource(), migrated, wire, 2);
                requireOssExtentProfile(processes.metadataDataSource(), migrated.fingerprint(), legacy.fingerprint(), true);
                prepareExtentContinuation(directory, migrated.fingerprint(), 2);
                processes.enrollExtentOssReadFixture(extentReadEvidence(workspace, migrated, 2));
                var successor = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes.metadataDataSource(), successor, wire, 3);
                requireOssExtentProfile(processes.metadataDataSource(), successor.fingerprint(),
                        migrated.fingerprint(), true);
                requireOssExtentRead(processes, wire, legacy.fingerprint(), 1, 0);
                requireOssExtentRead(processes, wire, migrated.fingerprint(), 2, 0);
                requireOssExtentRead(processes, wire, migrated.fingerprint(), 2, 1);
                requireOssExtentRead(processes, wire, successor.fingerprint(), 3, 2);
                // Current packaged CLI verifies the same admitted table after the prior runtime is drained.
                var currentCatalog = processes.query("SHOW TABLES FROM " + CATALOG + ".default", ResultProtocol.GRPC_TLS);
                assertThat(IndependentLocalProcesses.outputRows(currentCatalog.output())).singleElement()
                        .satisfies(row -> assertThat(row).contains(ManagedBlobQualificationMain.TABLE));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original OSS extent diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void qualifyCurrentExtent(Path workspace, boolean append, boolean held) throws Exception {
        try (var ca = new TestTlsAuthority(workspace);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("original-blob", "localhost", false)), bytes -> {
                            var checksum = new CRC64();
                            checksum.update(bytes, 0, bytes.length);
                            return checksum.getValue();
                        }, Md5Utils::md5AsBase64);
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.allowCatalog(CATALOG, "default");
            processes.enableOrdinaryWriteReceipts();
            processes.enableBlobExtentFixtureWorkers();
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
                OriginalBlobAdmissionEvidence.install(processes.metadataDataSource());
                Files.writeString(directory.resolve("genesis-definition-only"), "metadata only");
                var input = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                        ProcessSecurityAuthority.TENANT, true);
                var staged = directory.resolve("input.staging");
                JsonMapperFactory.shared().writeValue(staged.toFile(), input);
                Files.move(staged, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                await("real allocated version-zero OSS definition").atMost(Duration.ofMinutes(3))
                        .until(() -> processes.coordinatorReceiptReady(directory.resolve("definition-ready")));
                var genesis = originalOssGenesisEvidence(processes.metadataDataSource(), wire.endpoint(),
                        workspace.resolve("original-oss-genesis.json"));
                assertThat(wire.requests()).noneMatch(request -> request.method().equals("PUT"));
                JsonMapperFactory.shared().writeValue(directory.resolve("genesis-resume.json").toFile(),
                        genesis.definition());
                Files.delete(directory.resolve("genesis-definition-only"));
                processes.enrollBlobExtentFixture(genesis.cohort(), workspace.resolve("original-oss-genesis.json"));
                var first = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes.metadataDataSource(), first, wire, 1);
                requireOssExtentProfile(processes.metadataDataSource(), first.fingerprint(), null, true);
                IndependentLancePartitionDatasetE2ETest.requireDirectGenesisFixture(
                        processes.metadataDataSource(), first.fingerprint());
                assertThat(org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(
                        originalExtentFixtureSnapshot(processes.metadataDataSource(), first.fingerprint())))
                        .isEqualTo(genesis.cohort());
                if (append) {
                    prepareExtentContinuation(directory, first.fingerprint(), 1);
                } else {
                    Files.writeString(directory.resolve("extent-read-only"), "read only");
                }
                processes.enrollExtentOssReadFixture(extentReadEvidence(workspace, first, 1));
                if (!append) {
                    requireOssExtentRead(processes, wire, first.fingerprint(), 1, 0);
                } else {
                    var second = readExtentContinuationReceipt(processes, directory);
                    requireOssExtentRead(processes, wire, first.fingerprint(), 1, 0);
                    verifyOriginal(processes.metadataDataSource(), second, wire, 2);
                    requireOssExtentProfile(processes.metadataDataSource(), second.fingerprint(), first.fingerprint(), true);
                    requireOssExtentRead(processes, wire, second.fingerprint(), 2, 0);
                    requireOssExtentRead(processes, wire, second.fingerprint(), 2, 1);
                    if (held) {
                        prepareExtentContinuation(directory, second.fingerprint(), 2, true);
                        processes.enrollOrdinaryWorkers();
                        var third = readExtentContinuationReceipt(processes, directory);
                        verifyOriginal(processes.metadataDataSource(), third, wire, 3);
                        requireOssExtentProfile(processes.metadataDataSource(), third.fingerprint(), second.fingerprint(), true);
                        verifyHeldMedia(processes.metadataDataSource(),
                                new ManagedBlobQualificationMain.OssHeldGenerations(first, second, third), wire);
                        byte[] copied = java.util.Arrays.copyOfRange(ManagedBlobQualificationMain.mediaBytes(0),
                                Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_OFFSET),
                                Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_OFFSET
                                        + ManagedBlobQualificationMain.HELD_OSS_BYTES));
                        requireOssExtentRead(processes, wire, third.fingerprint(), 3, 2, copied);
                    }
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Current OSS extent diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private record OssGenesisEvidence(ManagedBlobQualificationMain.GenesisDefinition definition, String cohort) {}

    private static OssGenesisEvidence originalOssGenesisEvidence(DataSource db, String endpoint, Path report)
            throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT h.*,d.revision AS deployment_revision,
                       d.properties->>'native.storage.oss.endpoint' AS provider_endpoint,
                       d.properties->>'native.storage.oss.region' AS provider_region,
                       d.properties->>'native.storage.oss.path-style-access' AS path_style,
                       d.properties->>'native.storage.oss.tls-enabled' AS tls,
                       d.properties->>'native.storage.oss.sse-type' AS sse,
                       (SELECT count(*) FROM managed_source_publications p
                        WHERE p.catalog_name=h.catalog_name AND p.catalog_incarnation=h.catalog_incarnation
                          AND p.tenant_id=h.tenant_id AND p.table_id=h.table_id AND p.generation=h.generation)
                          AS publications
                  FROM managed_source_heads h JOIN catalog_definitions d
                    ON d.name=h.catalog_name AND d.incarnation_id=h.catalog_incarnation AND d.state='ACTIVE'
                 WHERE h.catalog_name=? AND h.tenant_id=? AND h.schema_name='default' AND h.table_name=?
                """)) {
            query.setString(1, CATALOG);
            query.setString(2, ProcessSecurityAuthority.TENANT);
            query.setString(3, ManagedBlobQualificationMain.TABLE);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("visible_version")).isZero();
                assertThat(row.getLong("row_count")).isZero();
                assertThat(row.getLong("publications")).isZero();
                assertThat(row.getString("provider_endpoint")).isEqualTo(endpoint);
                assertThat(row.getString("provider_region")).isEqualTo("cn-hangzhou");
                assertThat(row.getString("path_style")).isEqualTo("true");
                assertThat(row.getString("tls")).isEqualTo("true");
                assertThat(row.getString("sse")).isEqualTo("AES256");
                var definition = new ManagedBlobQualificationMain.GenesisDefinition(
                        row.getString("catalog_incarnation"), row.getLong("deployment_revision"),
                        row.getString("tenant_id"), row.getString("table_id"), row.getLong("generation"),
                        row.getLong("revision"), row.getString("dataset_uri"),
                        java.util.HexFormat.of().formatHex(row.getBytes("schema_sha256")));
                var route = java.util.Map.of("native.storage.oss.endpoint", endpoint,
                        "native.storage.oss.region", row.getString("provider_region"),
                        "native.storage.oss.path-style-access", row.getString("path_style"),
                        "native.storage.oss.tls-enabled", row.getString("tls"),
                        "native.storage.oss.sse-type", row.getString("sse"));
                var options = org.pangrova.protocol.catalog.CatalogStorageRoutingContract
                        .originalOssEncryptionOptions(route);
                var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                        org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                        org.pangrova.common.enums.StorageType.OSS, definition.datasetUri(),
                        endpoint, row.getString("provider_region"), java.util.Map.of(), options);
                var state = new org.pangrova.connector.api.metadata.SourceTableState(
                        new org.pangrova.connector.api.metadata.SourceTableKey(definition.tenant(),
                                new org.pangrova.connector.api.metadata.table.SchemaTableName("default",
                                        ManagedBlobQualificationMain.TABLE)),
                        definition.tableId(), definition.datasetUri(), definition.generation(), definition.revision(),
                        0, 0, row.getBytes("schema_sha256"), row.getBytes("payload"));
                var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                        CATALOG, definition.catalogIncarnation(), definition.catalogRevision());
                var exact = new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(
                        state, deployment, location.revisionScopeSha256());
                String cohort = "LANCE:OSS:BLOB_EXTENT_ABI49_V1:" + java.util.HexFormat.of().formatHex(
                        org.pangrova.protocol.catalog.LanceBlobExtentProfile.sourceScope(exact));
                JsonMapperFactory.shared().writeValue(report.toFile(), java.util.Map.of("testOnly", true,
                        "definition", definition, "exactProviderScope", location.revisionScopeSha256(), "scope", cohort));
                assertThat(row.next()).isFalse();
                return new OssGenesisEvidence(definition, cohort);
            }
        }
    }

    private static Path extentReadEvidence(Path workspace, ManagedBlobQualificationMain.InitialOss accepted, int version)
            throws Exception {
        Path report = workspace.resolve("extent-oss-accepted-read-parent.json");
        JsonMapperFactory.shared().writeValue(report.toFile(), java.util.Map.of("testOnly", true,
                "accepted", accepted.fingerprint(), "sourceVersion", version,
                "purpose", "independent original provider read fixture to be observed"));
        return report;
    }

    private static void requireOssExtentRead(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            String fingerprint, long version, int rowId) throws Exception {
        requireOssExtentRead(processes, wire, fingerprint, version, rowId,
                ManagedBlobQualificationMain.mediaBytes(rowId));
    }

    private static void requireOssExtentRead(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            String fingerprint, long version, int rowId, byte[] expected) throws Exception {
        String path;
        String providerVersion;
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement("""
                SELECT r.object_key,r.version_id FROM managed_source_publications p
                JOIN managed_source_exact_closure_receipts r
                  ON r.fingerprint=p.fingerprint AND r.relative_path=p.manifest_relative_path
                WHERE p.fingerprint=? AND p.published_version=? AND p.state='ACCEPTED' AND r.provider='OSS'
                """)) {
            query.setString(1, fingerprint);
            query.setLong(2, version);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                path = "/" + BUCKET + "/" + row.getString(1);
                providerVersion = row.getString(2);
                assertThat(row.next()).isFalse();
            }
        }
        int from = wire.requests().size();
        String call = "CALL " + CATALOG + ".read_blob('default." + ManagedBlobQualificationMain.TABLE
                + "', 'payload', " + version + ", " + rowId + ", 65529, 47)";
        try (var c = processes.openJdbc(); var sql = c.createStatement(); var row = sql.executeQuery(call)) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(2)).isEqualTo(expected.length);
            assertThat(java.util.Base64.getDecoder().decode(row.getString(3)))
                    .containsExactly(java.util.Arrays.copyOfRange(expected, 65529, 65576));
            assertThat(row.next()).isFalse();
        }
        assertThat(manifestReads(wire, from, path, providerVersion).gets()).isPositive();
    }

    private static ManagedBlobQualificationMain.InitialOss readExtentContinuationReceipt(
            IndependentLocalProcesses processes, Path directory) throws Exception {
        var receipt = directory.resolve("receipt.json");
        await("original OSS extent Native producer and independent observer")
                .atMost(Duration.ofMinutes(9)).until(() -> processes.coordinatorReceiptReady(receipt));
        return JsonMapperFactory.shared().readValue(receipt.toFile(), ManagedBlobQualificationMain.InitialOss.class);
    }

    private static void prepareExtentContinuation(Path directory, String parent, int version) throws Exception {
        prepareExtentContinuation(directory, parent, version, false);
    }

    private static void prepareExtentContinuation(Path directory, String parent, int version, boolean heldMedia)
            throws Exception {
        Files.move(directory.resolve("receipt.json"), directory.resolve("receipt-" + version + ".json"));
        Path staged = directory.resolve("extent-continuation.staging");
        JsonMapperFactory.shared().writeValue(staged.toFile(),
                new ManagedBlobQualificationMain.ExtentContinuation(parent, version, heldMedia));
        Files.move(staged, directory.resolve("extent-continuation.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private static org.pangrova.connector.api.metadata.AcceptedSourceSnapshot originalExtentFixtureSnapshot(
            DataSource db, String fingerprint) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT * FROM managed_source_publications WHERE fingerprint=? AND state='ACCEPTED'
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var value = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                        new org.pangrova.connector.api.metadata.SourceCatalogDeployment(row.getString("catalog_name"),
                                row.getString("catalog_incarnation"), row.getLong("catalog_revision")),
                        row.getString("tenant_id"), row.getString("table_id"), row.getLong("generation"),
                        row.getString("dataset_uri"), row.getLong("published_version"),
                        row.getString("manifest_relative_path"), row.getBytes("manifest_sha256"),
                        row.getBytes("schema_sha256"), row.getLong("manifest_size"), row.getString("naming_scheme"),
                        fingerprint, row.getLong("catalog_revision"), row.getString("exact_revision_scope_sha256"));
                assertThat(row.next()).isFalse();
                return value;
            }
        }
    }

    private static void requireOssExtentProfile(DataSource db, String fingerprint, String parent, boolean extent)
            throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT p.inherited_membership,i.protocol,
                       (SELECT count(*) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=p.fingerprint AND m.role='EXTENT_PACK' AND m.provider='OSS') AS packs,
                       (SELECT count(*) FROM managed_source_exact_closure_members m
                        WHERE m.fingerprint=p.fingerprint) AS normalized_members
                  FROM managed_source_publications p JOIN managed_source_exact_closure_intents i USING(fingerprint)
                 WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("inherited_membership")).isEqualTo(parent);
                assertThat(row.getInt("protocol")).isEqualTo(extent ? 2 : 1);
                assertThat(row.getLong("packs")).isEqualTo(extent ? 1L : 0L);
                if (extent) assertThat(row.getLong("normalized_members")).isZero();
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void qualify(Path workspace, boolean append, boolean held) throws Exception {
        qualify(workspace, append, held, false);
    }

    private static void qualify(Path workspace, boolean append, boolean held, boolean stagePublicOss)
            throws Exception {
        try (var ca = new TestTlsAuthority(workspace);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("original-blob", "localhost", false)), bytes -> {
                            var checksum = new CRC64();
                            checksum.update(bytes, 0, bytes.length);
                            return checksum.getValue();
                        }, Md5Utils::md5AsBase64);
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            processes.useHistoricalBlobRuntime();
            processes.allowCatalog(CATALOG, "default");
            var directory = held ? processes.enableOriginalOssBlobHeldQualification(ca.root())
                    : processes.enableOriginalOssBlobQualification(ca.root());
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
                        ProcessSecurityAuthority.TENANT, true, append,
                        held ? processes.originalOssHeldRead() : null, stagePublicOss);
                OriginalBlobAdmissionEvidence.install(processes.metadataDataSource());
                var staging = directory.resolve("input.staging");
                JsonMapperFactory.shared().writeValue(staging.toFile(), input);
                Files.move(staging, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                var receipt = directory.resolve("receipt.json");
                await("original OSS Blob Native producer, independent observation and original CAS")
                        .atMost(Duration.ofMinutes(9)).until(() -> processes.coordinatorReceiptReady(receipt));
                if (held) {
                    var generations = JsonMapperFactory.shared().readValue(receipt.toFile(),
                            ManagedBlobQualificationMain.OssHeldGenerations.class);
                    verifyOriginal(processes.metadataDataSource(), generations.initial(), wire, 1);
                    verifyOriginal(processes.metadataDataSource(), generations.appended(), wire, 2);
                    verifyOriginal(processes.metadataDataSource(), generations.referenced(), wire, 3);
                    verifyInherited(processes.metadataDataSource(), new ManagedBlobQualificationMain.OssGenerations(
                            generations.initial(), generations.appended()));
                    verifyInherited(processes.metadataDataSource(), new ManagedBlobQualificationMain.OssGenerations(
                            generations.appended(), generations.referenced()));
                    verifyHeldMedia(processes.metadataDataSource(), generations, wire);
                    verifyPublicWindows(processes, workspace, generations.referenced(), wire);
                    verifyHistoricalWindows(processes, Files.createDirectory(workspace.resolve("historical")),
                            generations.appended(), wire);
                    if (stagePublicOss) {
                        var priorEvidence = Files.createDirectory(directory.resolve("prior-read"));
                        var prior = observeHistoricalWindow(processes, generations.appended(), priorEvidence, wire);
                        processes.upgradeHistoricalOssPublicReadRuntime(prior);
                        verifyPublicWindows(processes, Files.createDirectory(workspace.resolve("current-history")),
                                generations.referenced(), wire);
                        verifyHistoricalWindows(processes, Files.createDirectory(workspace.resolve("current-v2")),
                                generations.appended(), wire);
                        var observations = Files.createDirectory(directory.resolve("pre-admission"));
                        var retained = observeHistoricalWindow(processes, generations.appended(), observations, wire);
                        var publicGates = assertPublicDatasetBlobUnavailable(processes, wire, observations);
                        var roles = org.pangrova.server.bootstrap.enums.TrustedReleaseRole.OSS_RETAINED_BLOB_READ;
                        publicGates.put(roles, retained);
                        verifyPublicHistoricalDataset(processes, directory, generations.appended(), wire, publicGates);
                    } else {
                        assertPublicDatasetBlobUnavailable(processes, wire, null);
                        processes.restartWithRetainedBlobAcceptance(receipt);
                        assertPublicDatasetBlobUnavailable(processes, wire, null);
                        verifyPublicWindows(processes, Files.createDirectory(workspace.resolve("signed")),
                                generations.referenced(), wire);
                        verifyHistoricalWindows(processes,
                                Files.createDirectory(workspace.resolve("signed-historical")),
                                generations.appended(), wire);
                    }
                } else if (append) {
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

    private static java.util.EnumMap<org.pangrova.server.bootstrap.enums.TrustedReleaseRole, Path>
            assertPublicDatasetBlobUnavailable(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
                    Path reportDirectory) throws Exception {
        String route = "/v1/training-datasets/spec_catalog/default/oss_historical_blob/versions/1";
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", "a".repeat(64))
                .put("column", "payload").put("rowId", 0).put("offset", 0).put("length", 1);
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        int before = wire.requests().size();
        var rest = api.request("POST", route + "/blob-window", request);
        var flight = api.request("POST", route + "/blob-flight", request);
        assertThat(rest.statusCode()).isEqualTo(404);
        assertThat(rest.body()).contains("Public Dataset Blob window is unavailable");
        assertThat(flight.statusCode()).isEqualTo(404);
        assertThat(flight.body()).contains("Public Dataset Blob Flight is unavailable");
        assertThat(wire.requests()).hasSize(before);
        var reports = new java.util.EnumMap<org.pangrova.server.bootstrap.enums.TrustedReleaseRole, Path>(
                org.pangrova.server.bootstrap.enums.TrustedReleaseRole.class);
        if (reportDirectory != null) {
            // These are observed pre-admission denials, not successful REST/Flight or production acceptance.
            reports.put(org.pangrova.server.bootstrap.enums.TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
                    Files.writeString(reportDirectory.resolve("rest-denial.txt"),
                            rest.statusCode() + ":" + rest.body()));
            reports.put(org.pangrova.server.bootstrap.enums.TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
                    Files.writeString(reportDirectory.resolve("flight-denial.txt"),
                            flight.statusCode() + ":" + flight.body()));
        }
        return reports;
    }

    private record HistoricalObject(String manifest, String path, String version) {}

    private static HistoricalObject historicalObject(DataSource db, String fingerprint) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT encode(p.manifest_sha256, 'hex'), r.object_key, r.version_id
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_receipts r
                    ON r.fingerprint=p.fingerprint AND r.relative_path=p.manifest_relative_path
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.published_version=2 AND r.provider='OSS'
                """)) {
            statement.setString(1, fingerprint);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var physical = new HistoricalObject(rows.getString(1), "/" + BUCKET + "/" + rows.getString(2),
                        rows.getString(3));
                assertThat(rows.next()).isFalse();
                return physical;
            }
        }
    }

    private static Path observeHistoricalWindow(IndependentLocalProcesses processes,
            ManagedBlobQualificationMain.InitialOss original, Path directory, OssVersionedObjectFixture wire)
            throws Exception {
        var physical = historicalObject(processes.metadataDataSource(), original.fingerprint());
        int start = wire.requests().size();
        try (var client = processes.coordinatorClientBuilder().build()) {
            var media = client.mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE,
                    "payload", 2, 0, java.util.Map.of(), Duration.ofSeconds(45)).orElseThrow();
            assertThat(media.manifestSha256()).isEqualTo(physical.manifest());
            var bytes = media.readAt(11, 32);
            assertThat(bytes).containsExactly(java.util.Arrays.copyOfRange(
                    ManagedBlobQualificationMain.mediaBytes(0), 11, 43));
            var reads = manifestReads(wire, start, physical.path(), physical.version());
            return Files.writeString(directory.resolve("retained-observation.txt"), physical.manifest() + ":"
                    + physical.version() + ":" + Sha256Digests.sha256Hex(bytes) + ":" + reads.gets());
        }
    }

    private static void verifyPublicHistoricalDataset(IndependentLocalProcesses processes, Path directory,
            ManagedBlobQualificationMain.InitialOss original, OssVersionedObjectFixture wire,
            java.util.Map<org.pangrova.server.bootstrap.enums.TrustedReleaseRole, Path> observedReports)
            throws Exception {
        var worker = processes.restartWithStagedPublicOssBlobFixture(directory, observedReports);
        var source = CATALOG + ".default." + ManagedBlobQualificationMain.TABLE;
        var dataset = "spec_catalog.default.oss_historical_blob";
        var definition = JsonMapperFactory.shared().writeValueAsString(java.util.Map.of(
                "source_snapshots", java.util.Map.of(source, "2"),
                "source_query", "SELECT payload FROM " + source,
                "schema", java.util.Map.of("payload", "ROW(data VARBINARY, uri VARCHAR)"),
                "lineage", java.util.List.of(source),
                "retention_until_epoch_ms", java.time.Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", ResultProtocol.GRPC_TLS);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION 1", ResultProtocol.GRPC_TLS);
        var physical = historicalObject(processes.metadataDataSource(), original.fingerprint());
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("spec_catalog", "default",
                "oss_historical_blob", 1);
        var window = new org.pangrova.common.client.dataset.DatasetBlobWindow("payload", 0, 11, 32);
        var all = ManagedBlobQualificationMain.mediaBytes(0);
        var expected = java.util.Arrays.copyOfRange(all, 11, 43);
        try (var connection = processes.coordinatorClientBuilder().build()) {
            var client = connection.trainingDatasets();
            var published = client.versionStatus(id);
            assertThat(published.sourceVersions()).singleElement()
                    .satisfies(member -> assertThat(member.snapshot()).isEqualTo("2"));
            int beforeRest = wire.requests().size();
            var rest = client.readBlobWindow(published, window, Duration.ofSeconds(25));
            assertThat(rest.sourceManifestSha256()).isEqualTo(physical.manifest());
            assertThat(rest.bytes().orElseThrow()).containsExactly(expected);
            manifestReads(wire, beforeRest, physical.path(), physical.version());
            org.slf4j.LoggerFactory.getLogger(IndependentOssManagedBlobPublicationE2ETest.class)
                    .info("event=retained_dataset_oss_blob_rest_observed sourceVersion=2 offset=11 bytes=32 "
                                    + "datasetManifestSha256={} sourceManifestSha256={} windowSha256={}",
                            published.manifestSha256(), rest.sourceManifestSha256(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(rest.bytes().orElseThrow()));
            int beforeFlight = wire.requests().size();
            try (var cursor = client.openBlobFlight(published, window, Duration.ofSeconds(25))) {
                assertThat(cursor.next()).isTrue();
                assertThat((byte[]) cursor.value(0))
                        .containsExactly(java.util.HexFormat.of().parseHex(published.manifestSha256()));
                assertThat((byte[]) cursor.value(1))
                        .containsExactly(java.util.HexFormat.of().parseHex(physical.manifest()));
                assertThat(cursor.value(2)).isEqualTo(Long.valueOf(all.length));
                assertThat((byte[]) cursor.value(3)).containsExactly(expected);
                assertThat(cursor.next()).isFalse();
                assertThat(cursor.completion()).isPresent();
                IndependentManagedBlobPublicationE2ETest.awaitBlobFlightTerminal(processes, cursor.readId(),
                        worker, true);
                IndependentManagedBlobPublicationE2ETest.assertBlobReadRoot(processes.metadataDataSource(),
                        cursor.readId(), original.fingerprint());
            }
            manifestReads(wire, beforeFlight, physical.path(), physical.version());
            verifyHistoricalBlobCancellation(processes, wire, id, original.fingerprint(), all, worker);
            org.slf4j.LoggerFactory.getLogger(IndependentOssManagedBlobPublicationE2ETest.class)
                    .info("event=retained_dataset_oss_blob_native_flight_observed sourceVersion=2 "
                                    + "datasetManifestSha256={} sourceManifestSha256={} bytes=32",
                            published.manifestSha256(), physical.manifest());
        }
    }

    private static void verifyHistoricalBlobCancellation(IndependentLocalProcesses processes,
            OssVersionedObjectFixture wire, org.pangrova.common.client.dataset.DatasetVersionId id,
            String fingerprint, byte[] originalBytes, org.pangrova.protocol.v2.WorkerExecutionIdentity worker)
            throws Exception {
        String path;
        String version;
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT r.object_key,r.version_id FROM managed_source_exact_closure_members m
                        JOIN managed_source_exact_closure_receipts r
                          ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                        WHERE m.fingerprint=? AND r.provider='OSS' AND r.size_bytes=? AND r.content_sha256=?
                        """)) {
            query.setString(1, fingerprint);
            query.setInt(2, originalBytes.length);
            query.setString(3, Sha256Digests.sha256Hex(originalBytes));
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                path = "/" + BUCKET + "/" + rows.getString(1);
                version = rows.getString(2);
                assertThat(rows.next()).isFalse();
            }
        }
        var held = wire.holdNextRangedGet(path, version);
        IndependentManagedBlobPublicationE2ETest.verifyCancellationDuringVersionedMediaRead(
                processes, id, fingerprint, worker, held::releaseBeforeDeadline, held::requireProviderResponse);
    }

    private static void verifyPublicWindows(IndependentLocalProcesses processes, Path workspace,
            ManagedBlobQualificationMain.InitialOss latest, OssVersionedObjectFixture wire) throws Exception {
        String manifest;
        String manifestPath;
        String manifestVersion;
        try (var db = processes.metadataDataSource().getConnection();
             var lookup = db.prepareStatement("""
                     SELECT p.manifest_sha256, r.object_key, r.version_id
                       FROM managed_source_publications p
                       JOIN managed_source_exact_closure_receipts r
                         ON r.fingerprint=p.fingerprint AND r.relative_path=p.manifest_relative_path
                      WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.published_version=3 AND r.provider='OSS'
                     """)) {
            lookup.setString(1, latest.fingerprint());
            try (var rows = lookup.executeQuery()) {
                assertThat(rows.next()).isTrue();
                manifest = java.util.HexFormat.of().formatHex(rows.getBytes(1));
                manifestPath = "/" + BUCKET + "/" + rows.getString(2);
                manifestVersion = rows.getString(3);
                assertThat(rows.next()).isFalse();
            }
        }
        var expected = ManagedBlobQualificationMain.mediaBytes(0);
        try (var client = processes.coordinatorClientBuilder().build()) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> client.mediaRef(CATALOG, "default",
                    ManagedBlobQualificationMain.TABLE, "payload", 4, 0, java.util.Map.of(), Duration.ofSeconds(45)))
                    .isInstanceOf(org.pangrova.common.client.exception.PangrovaClientException.class);
            int firstStart = wire.requests().size();
            var media = client.mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE,
                    "payload", 3, 0, java.util.Map.of(), Duration.ofSeconds(45)).orElseThrow();
            var firstLocation = manifestReads(wire, firstStart, manifestPath, manifestVersion);
            assertThat(media.manifestSha256()).isEqualTo(manifest);
            assertThat(media.size()).isEqualTo(expected.length);
            assertThat(media.readAt(65530, 24)).containsExactly(java.util.Arrays.copyOfRange(expected, 65530, 65554));
            int laterStart = wire.requests().size();
            var copy = client.mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE,
                    "payload", 3, 2, java.util.Map.of(), Duration.ofSeconds(45)).orElseThrow();
            var laterLocation = manifestReads(wire, laterStart, manifestPath, manifestVersion);
            assertThat(copy.manifestSha256()).isEqualTo(manifest);
            int start = Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_OFFSET);
            int end = start + Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_BYTES);
            assertThat(copy.size()).isEqualTo(end - start);
            byte[] actual = new byte[end - start];
            try (var channel = copy.open()) {
                var destination = java.nio.ByteBuffer.wrap(actual);
                while (destination.hasRemaining()) assertThat(channel.read(destination)).isPositive();
                assertThat(channel.read(java.nio.ByteBuffer.allocate(1))).isEqualTo(-1);
            }
            assertThat(actual).containsExactly(java.util.Arrays.copyOfRange(expected, start, end));
            try (var jdbc = processes.openJdbc()) {
                var selected = jdbc.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class)
                        .mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE, "payload", 3, 2)
                        .orElseThrow();
                assertThat(selected.manifestSha256()).isEqualTo(manifest);
                assertThat(selected.readAt(end - start - 17, 17))
                        .containsExactly(java.util.Arrays.copyOfRange(expected, end - 17, end));
            }
            ClientMediaWindows.verifyCli(processes, workspace, CATALOG, ManagedBlobQualificationMain.TABLE,
                    3, 2, manifest, actual);
            processes.verifyInstalledMediaClient(manifest, Sha256Digests.sha256Hex(actual), "--current-oss");
            org.slf4j.LoggerFactory.getLogger(IndependentOssManagedBlobPublicationE2ETest.class)
                    .info("Public OSS window version=3 execution={} manifest={} sha256={}",
                            latest.executionId(), manifest, Sha256Digests.sha256Hex(actual));
            org.slf4j.LoggerFactory.getLogger(IndependentOssManagedBlobPublicationE2ETest.class)
                    .info("Versioned manifest GETs during public mediaRef: early={} later={}",
                            firstLocation, laterLocation);
        }
        try (var db = processes.metadataDataSource().getConnection();
             var pins = db.prepareStatement("SELECT count(*), count(released_at) "
                     + "FROM managed_source_retained_snapshot_pins WHERE fingerprint=? "
                     + "AND owner_namespace LIKE 'blob-read:%'")) {
            pins.setString(1, latest.fingerprint());
            try (var rows = pins.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isGreaterThanOrEqualTo(5);
                assertThat(rows.getLong(2)).isEqualTo(rows.getLong(1));
            }
        }
    }

    private static void verifyHistoricalWindows(IndependentLocalProcesses processes, Path workspace,
            ManagedBlobQualificationMain.InitialOss historical, OssVersionedObjectFixture wire) throws Exception {
        String manifest;
        String path;
        String version;
        try (var db = processes.metadataDataSource().getConnection();
                var query = db.prepareStatement("""
                        SELECT encode(p.manifest_sha256,'hex'), r.object_key, r.version_id
                          FROM managed_source_publications p
                          JOIN managed_source_exact_closure_receipts r
                            ON r.fingerprint=p.fingerprint AND r.relative_path=p.manifest_relative_path
                         WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.published_version=2 AND r.provider='OSS'
                        """)) {
            query.setString(1, historical.fingerprint());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                manifest = row.getString(1);
                path = "/" + BUCKET + "/" + row.getString(2);
                version = row.getString(3);
                assertThat(row.next()).isFalse();
            }
        }
        var expected = ManagedBlobQualificationMain.mediaBytes(0);
        int start = wire.requests().size();
        try (var client = processes.coordinatorClientBuilder().build()) {
            var media = client.mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE,
                    "payload", 2, 0, java.util.Map.of(), Duration.ofSeconds(45)).orElseThrow();
            assertThat(media.manifestSha256()).isEqualTo(manifest);
            assertThat(media.size()).isEqualTo(expected.length);
            assertThat(media.readAt(65530, 24)).containsExactly(java.util.Arrays.copyOfRange(expected, 65530, 65554));
        }
        try (var jdbc = processes.openJdbc()) {
            var ref = jdbc.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class)
                    .mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE, "payload", 2, 0).orElseThrow();
            assertThat(ref.manifestSha256()).isEqualTo(manifest);
            assertThat(ref.readAt(5, 11)).containsExactly(java.util.Arrays.copyOfRange(expected, 5, 16));
        }
        ClientMediaWindows.verifyCli(processes, workspace, CATALOG, ManagedBlobQualificationMain.TABLE,
                2, 0, manifest, expected);
        processes.verifyInstalledMediaClient(manifest, Sha256Digests.sha256Hex(expected), "--historical-oss");
        manifestReads(wire, start, path, version);
    }

    private record ManifestReads(long gets, long bytes) {}

    private static ManifestReads manifestReads(
            OssVersionedObjectFixture wire, int from, String path, String version) {
        var requests = wire.requests();
        var matching = requests.subList(from, requests.size()).stream()
                .filter(request -> request.method().equals("GET") && request.path().equals(path)
                        && request.bytes() > 0)
                .toList();
        assertThat(matching).isNotEmpty().allSatisfy(
                request -> assertThat(request.query()).isEqualTo("versionId=" + version));
        return new ManifestReads(matching.size(), matching.stream()
                .mapToLong(OssVersionedObjectFixture.Request::bytes).sum());
    }

    private static void verifyOriginal(DataSource db, ManagedBlobQualificationMain.InitialOss initial,
            OssVersionedObjectFixture wire, long version) throws Exception {
        var committed = new JdbcWriteCommitJournal(db).getReceipt(initial.executionId()).orElseThrow();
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

    private static void verifyHeldMedia(DataSource db, ManagedBlobQualificationMain.OssHeldGenerations generations,
            OssVersionedObjectFixture wire) throws Exception {
        var referenced = generations.referenced();
        var entry = OriginalBlobAdmissionEvidence.read(db, referenced.executionId());
        var original = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(entry.writeOutputBinding())
                .getLance().getOriginalInputAllocation();
        assertThat(original.hasRetainedMedia()).isTrue();
        var media = original.getRetainedMedia();
        assertThat(media.getExecutionId()).isEqualTo(referenced.executionId());
        assertThat(media.getSelection().getAcceptedSnapshot().getMembershipId())
                .isEqualTo(generations.appended().fingerprint());
        assertThat(media.getRangeOffset()).isEqualTo(ManagedBlobQualificationMain.HELD_OSS_OFFSET);
        assertThat(media.getRangeLength()).isEqualTo(ManagedBlobQualificationMain.HELD_OSS_BYTES);
        var expected = java.util.Arrays.copyOfRange(ManagedBlobQualificationMain.mediaBytes(0),
                Math.toIntExact(media.getRangeOffset()), Math.toIntExact(media.getRangeOffset() + media.getRangeLength()));
        assertThat(media.getRangeSha256().getDigest().toByteArray()).isEqualTo(Sha256Digests.sha256().digest(expected));
        var scope = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .decode(entry.authorizationScope());
        assertThat(scope.permissions()).anyMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT
                && permission.readMode() == org.pangrova.security.api.enums.AuthorizedReadMode.RAW_READ
                && permission.columns().equals(java.util.Set.of("payload")));
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(referenced.executionId());
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT released_at FROM managed_source_retained_snapshot_pins
                WHERE fingerprint=? AND owner_namespace=? AND owner_generation=? AND owner_attempt=?
                """)) {
            query.setString(1, generations.appended().fingerprint());
            query.setString(2, owner.indexId());
            query.setInt(3, owner.generation());
            query.setString(4, owner.attemptId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getTimestamp(1)).isNotNull();
                assertThat(row.next()).isFalse();
            }
        }
        var payload = media.getPayload().getRevision();
        String path = "/" + BUCKET + "/" + payload.getObjectKey();
        String version = payload.getVersionId();
        assertThat(wire.historicalObject(path, version)).isPresent();
        assertThat(wire.requests().stream().filter(call -> call.path().equals(path)
                && call.method().equals("PUT"))).hasSize(1);
        assertThat(wire.requests().stream().filter(call -> call.path().equals(path)
                && call.method().equals("GET") && ("versionId=" + version).equals(call.query())
                && call.bytes() > 0).count()).isGreaterThanOrEqualTo(2);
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
                    assertThat(stored.sha256()).isEqualTo(row.getString("sha256"));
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
