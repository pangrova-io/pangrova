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
    void privateOriginalOssHeldMediaUsesOriginalReadOwnerAndPublishesThirdGeneration(@TempDir Path workspace)
            throws Exception {
        qualifyCurrentExtent(workspace, false);
    }

    @Test
    void publishedHistoricalDatasetUsesExactOssOnPublicRestAndFlight(@TempDir Path workspace) throws Exception {
        qualifyCurrentExtent(workspace, true);
    }

    private static void qualifyCurrentExtent(Path workspace, boolean publicDataset) throws Exception {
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
                Files.writeString(directory.resolve("genesis-definition-only"), "metadata only");
                var input = new ManagedBlobQualificationMain.Input(processes.authenticatedFixtureActor(),
                        ProcessSecurityAuthority.TENANT, true);
                var staged = directory.resolve("input.staging");
                JsonMapperFactory.shared().writeValue(staged.toFile(), input);
                Files.move(staged, directory.resolve("input.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                await("real allocated version-zero OSS definition").atMost(Duration.ofMinutes(3))
                        .until(() -> processes.coordinatorReceiptReady(directory.resolve("definition-ready")));
                var genesis = originalOssGenesisEvidence(processes, directory.resolve("definition-ready"), wire.endpoint(),
                        workspace.resolve("original-oss-genesis.json"));
                assertThat(wire.requests()).noneMatch(request -> request.method().equals("PUT"));
                JsonMapperFactory.shared().writeValue(directory.resolve("genesis-resume.json").toFile(),
                        genesis.definition());
                Files.delete(directory.resolve("genesis-definition-only"));
                processes.enrollBlobExtentFixture(genesis.cohort(), workspace.resolve("original-oss-genesis.json"));
                var first = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes, directory, first, wire, 1);
                requireOssExtentProfile(processes,wire,first,1,null);
                var genesisStage=OriginalBlobStageWitness.read(directory,processes,CATALOG,ManagedBlobQualificationMain.TABLE,
                        first.executionId(),first.fingerprint(),1);
                assertThat(genesisStage.captured().genesis()).isTrue();
                assertThat(genesisStage.root().getRows()).isOne();
                assertThat(genesisStage.root().getDataObjects()).isBetween(1L,256L);
                assertThat(genesisStage.root().getParentPackSha256()).isEqualTo(com.google.protobuf.ByteString.EMPTY);
                assertThat("LANCE:OSS:BLOB_EXTENT_ABI49_V1:"+OriginalBlobStageWitness.hex(genesisStage.root().getSourceScopeSha256()))
                        .isEqualTo(genesis.cohort());
                // Exercise the original head before any append, then read the same version after publication.
                Files.writeString(directory.resolve("extent-read-only"), "read only");
                processes.enrollExtentOssReadFixture(extentReadEvidence(workspace, first, 1));
                requireOssExtentRead(processes, wire, first, 1, 0);
                prepareExtentContinuation(directory, first.fingerprint(), 1);
                Files.delete(directory.resolve("extent-read-only"));
                processes.enrollOrdinaryWorkers();
                var second = readExtentContinuationReceipt(processes, directory);
                requireOssExtentRead(processes, wire, first, 1, 0);
                verifyOriginal(processes, directory, second, wire, 2);
                requireOssExtentProfile(processes,wire,second,2,first.fingerprint());
                requireOssExtentRead(processes, wire, second, 2, 0);
                requireOssExtentRead(processes, wire, second, 2, 1);
                if(publicDataset)Files.writeString(directory.resolve("observe-v3-readers"),"exact public OSS read cohort");
                prepareExtentContinuation(directory, second.fingerprint(), 2, true);
                processes.enrollOrdinaryWorkers();
                var third = readExtentContinuationReceipt(processes, directory);
                verifyOriginal(processes, directory, third, wire, 3);
                requireOssExtentProfile(processes,wire,third,3,second.fingerprint());
                verifyHeldMedia(processes,
                        new ManagedBlobQualificationMain.OssHeldGenerations(first, second, third), wire);
                byte[] copied = java.util.Arrays.copyOfRange(ManagedBlobQualificationMain.mediaBytes(0),
                        Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_OFFSET),
                        Math.toIntExact(ManagedBlobQualificationMain.HELD_OSS_OFFSET
                                + ManagedBlobQualificationMain.HELD_OSS_BYTES));
                requireOssExtentRead(processes, wire, third, 3, 2, copied);
                if (publicDataset) {
                    verifyPublicWindows(processes, workspace, directory, third, wire);
                    verifyHistoricalWindows(processes, Files.createDirectory(workspace.resolve("retained")),
                            second, wire);
                    var observations = Files.createDirectory(directory.resolve("pre-admission"));
                    var retained = observeHistoricalWindow(processes, second, observations, wire);
                    var gates = assertPublicDatasetBlobUnavailable(processes, wire, observations);
                    gates.put(org.pangrova.server.bootstrap.enums.TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                            retained);
                    verifyPublicHistoricalDataset(processes, directory, second, wire, gates);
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

    private static OssGenesisEvidence originalOssGenesisEvidence(IndependentLocalProcesses processes,
            Path ready, String endpoint, Path report) throws Exception {
        var cut=JsonMapperFactory.shared().readValue(ready.toFile(),ManagedBlobQualificationMain.GenesisCut.class);
        var original=cut.definition();
        var declaration=processes.sourceDeclaration(CATALOG);
        var deployment=declaration.deployment();
        assertThat(deployment.incarnation()).isEqualTo(original.catalogIncarnation());
        assertThat(deployment.revision()).isEqualTo(original.catalogRevision());
        assertThat(original.tenant()).isEqualTo(ProcessSecurityAuthority.TENANT);
        var route=declaration.properties();
        assertThat(route).containsEntry("native.storage.oss.endpoint",endpoint)
                .containsEntry("native.storage.oss.region","cn-hangzhou")
                .containsEntry("native.storage.oss.path-style-access","true")
                .containsEntry("native.storage.oss.tls-enabled","true")
                .containsEntry("native.storage.oss.sse-type","AES256");
        var options=org.pangrova.protocol.catalog.CatalogStorageRoutingContract.originalOssEncryptionOptions(route);
        var location=org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                org.pangrova.common.enums.StorageType.OSS,original.datasetUri(),endpoint,"cn-hangzhou",
                java.util.Map.of(),options);
        assertThat(cut.exactProviderScope()).isEqualTo(location.revisionScopeSha256());
        assertThat(cut.cohort()).matches("LANCE:OSS:BLOB_EXTENT_ABI49_V1:[0-9a-f]{64}");
        // Independent authenticated Meta process: count all original allocations, not just readable heads.
        var a=processes.stageAuthority();
        var coverage=a.meta().blobCustodyCounts(a.coordinator(),deployment,"default",ManagedBlobQualificationMain.TABLE,
                cut.uuid(),original.tableId(),original.datasetUri());
        assertThat(coverage.declaredRevision()).isPositive();
        assertThat(coverage.allocated()).isZero();
        assertThat(coverage.accepted()).isZero();
        JsonMapperFactory.shared().writeValue(report.toFile(),java.util.Map.of("testOnly",true,"definition",original,
                "exactProviderScope",cut.exactProviderScope(),"scope",cut.cohort(),"custody",coverage));
        return new OssGenesisEvidence(original,cut.cohort());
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
            ManagedBlobQualificationMain.InitialOss original, long version, int rowId) throws Exception {
        requireOssExtentRead(processes, wire, original, version, rowId,
                ManagedBlobQualificationMain.mediaBytes(rowId));
    }

    private static void requireOssExtentRead(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            ManagedBlobQualificationMain.InitialOss original, long version, int rowId, byte[] expected) throws Exception {
        var physical = historicalObject(processes, original, version);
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
        assertThat(manifestReads(wire, from, physical.path(), physical.version()).gets()).isPositive();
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

    private static void requireOssExtentProfile(IndependentLocalProcesses processes,OssVersionedObjectFixture wire,
            ManagedBlobQualificationMain.InitialOss original,int version,String parent)throws Exception {
        var authority=processes.stageAuthority();
        var sql=authority.meta().acceptedBlob(authority.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,version,
                original.executionId(),original.fingerprint());
        // Only the positive native EXTENT profile has a custody origin and a single original extent-pack receipt.
        // Flat/ordinary receipts cannot satisfy retainedBlob or the official pack-index checks.
        var selected=authority.meta().retainedBlob(authority.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,version);
        assertThat(selected.acceptance()).isEqualTo(sql);
        assertThat(selected.parentFingerprint()).isEqualTo(parent==null?"":parent);
        var pack=selected.pack();assertThat(pack.revision().provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        var path="/"+BUCKET+"/"+pack.revision().objectKey();
        var actual=wire.historicalObject(path,pack.revision().versionId()).orElseThrow();
        assertThat(actual.sha256()).isEqualTo(pack.sha256());assertThat((long)actual.bytes()).isEqualTo(pack.revision().sizeBytes());
        assertThat(wire.requests().stream().filter(r->r.path().equals(path)&&r.method().equals("PUT"))).hasSize(1);
        if(parent!=null){
            var prior=authority.meta().retainedBlob(authority.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,version-1);
            assertThat(prior.acceptance().fingerprint()).isEqualTo(parent);
            assertThat(selected.parentPack()).isEqualTo(prior.pack().sha256());
            assertThat(selected.revision()).isGreaterThan(prior.revision());
        }else assertThat(selected.parentPack()).isEmpty();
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
        // These are observed pre-admission denials, not successful REST/Flight or production acceptance.
        reports.put(org.pangrova.server.bootstrap.enums.TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
                Files.writeString(reportDirectory.resolve("rest-denial.txt"),
                        rest.statusCode() + ":" + rest.body()));
        reports.put(org.pangrova.server.bootstrap.enums.TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
                Files.writeString(reportDirectory.resolve("flight-denial.txt"),
                        flight.statusCode() + ":" + flight.body()));
        return reports;
    }

    private record HistoricalObject(String manifest, String path, String version) {}

    private static HistoricalObject historicalObject(IndependentLocalProcesses processes,
            ManagedBlobQualificationMain.InitialOss original, long version) throws Exception {
        var exact = processes.stageAuthority().acceptedBlob(CATALOG, ManagedBlobQualificationMain.TABLE, version,
                original.executionId(), original.fingerprint());
        var receipt = exact.manifest();
        var revision = receipt.revision();
        assertThat(revision.provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        assertThat(java.net.URI.create(receipt.uri()).getHost()).isEqualTo(BUCKET);
        return new HistoricalObject(receipt.sha256(), "/" + BUCKET + "/" + revision.objectKey(), revision.versionId());
    }

    private static Path observeHistoricalWindow(IndependentLocalProcesses processes,
            ManagedBlobQualificationMain.InitialOss original, Path directory, OssVersionedObjectFixture wire)
            throws Exception {
        var physical = historicalObject(processes, original, 2);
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
        var physical = historicalObject(processes, original, 2);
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
                IndependentManagedBlobPublicationE2ETest.assertBlobReadRoot(processes,id,
                        cursor.readId(), original.fingerprint());
            }
            manifestReads(wire, beforeFlight, physical.path(), physical.version());
            verifyHistoricalBlobCancellation(processes,directory, wire, id, original.fingerprint(), all, worker);
            org.slf4j.LoggerFactory.getLogger(IndependentOssManagedBlobPublicationE2ETest.class)
                    .info("event=retained_dataset_oss_blob_native_flight_observed sourceVersion=2 "
                                    + "datasetManifestSha256={} sourceManifestSha256={} bytes=32",
                            published.manifestSha256(), physical.manifest());
        }
    }

    private static void verifyHistoricalBlobCancellation(IndependentLocalProcesses processes,Path directory,
            OssVersionedObjectFixture wire, org.pangrova.common.client.dataset.DatasetVersionId id,
            String fingerprint, byte[] originalBytes, org.pangrova.protocol.v2.WorkerExecutionIdentity worker)
            throws Exception {
        var a=processes.stageAuthority();var parent=a.meta().retainedBlob(a.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,2);
        assertThat(parent.acceptance().fingerprint()).isEqualTo(fingerprint);
        var first=a.meta().retainedBlob(a.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,1);
        assertThat(parent.parentFingerprint()).isEqualTo(first.acceptance().fingerprint());
        var media=OriginalBlobStageWitness.read(directory,processes,CATALOG,ManagedBlobQualificationMain.TABLE,first.acceptance().execution(),
                first.acceptance().fingerprint(),1).media(originalBytes);
        assertThat(media.provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        String path="/"+BUCKET+"/"+media.objectKey();String version=media.versionId();
        var held = wire.holdNextRangedGet(path, version);
        IndependentManagedBlobPublicationE2ETest.verifyCancellationDuringVersionedMediaRead(
                processes, id, fingerprint, worker, held::releaseBeforeDeadline, held::requireProviderResponse);
    }

    private static void verifyPublicWindows(IndependentLocalProcesses processes, Path workspace, Path directory,
            ManagedBlobQualificationMain.InitialOss latest, OssVersionedObjectFixture wire) throws Exception {
        var physical = historicalObject(processes, latest, 3);
        var manifest = physical.manifest();
        var manifestPath = physical.path();
        var manifestVersion = physical.version();
        var scope=processes.stageAuthority();
        var head=scope.meta().originalLanceHead(scope.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE);
        assertThat(head.version()).isEqualTo(3);assertThat(head.blobFingerprint()).isEqualTo(latest.fingerprint());
        var cut=new ManagedBlobQualificationMain.PublicReadCut(head.table(),latest.fingerprint());
        var tmp=directory.resolve("public-read-cut.staging");
        JsonMapperFactory.shared().writeValue(tmp.toFile(),cut);
        Files.move(tmp,directory.resolve("public-read-cut.json"),java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        await("exact current OSS read cut").atMost(Duration.ofMinutes(3))
                .until(()->processes.coordinatorReceiptReady(directory.resolve("public-read-cut-ready")));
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
        Files.writeString(directory.resolve("public-read-cut-end"),"seal original public reads",java.nio.file.StandardOpenOption.CREATE_NEW);
        var file=directory.resolve("public-read-result.json");
        await("all original OSS reader releases").atMost(Duration.ofMinutes(3)).until(()->processes.coordinatorReceiptReady(file));
        var result=JsonMapperFactory.shared().readValue(file.toFile(),ManagedBlobQualificationMain.PublicReadReleases.class);
        assertThat(result.source()).isEqualTo(head.table());assertThat(result.fingerprint()).isEqualTo(latest.fingerprint());
        assertThat(result.originals().size()).isBetween(5,1024);
        assertThat(result.originals().stream().map(ManagedBlobQualificationMain.PublicReadRelease::query)).doesNotHaveDuplicates();
        for(var pin:result.originals()) {
            var journal=processes.history(pin.query());
            assertThat(journal.admission().queryId()).isEqualTo(pin.query());assertThat(journal.state()).isEqualTo("FINISHED");
            assertThat(journal.retired()).contains(true);assertThat(journal.completed()).isEqualTo(pin.terminal());
            assertThat(pin.acquired()).isPositive();assertThat(pin.retired()).isGreaterThan(pin.acquired());
        }
    }

    private static void verifyHistoricalWindows(IndependentLocalProcesses processes, Path workspace,
            ManagedBlobQualificationMain.InitialOss historical, OssVersionedObjectFixture wire) throws Exception {
        var authority=processes.stageAuthority();
        var accepted=authority.meta().acceptedBlob(authority.coordinator(),CATALOG,"default",ManagedBlobQualificationMain.TABLE,
                2,historical.executionId(),historical.fingerprint());
        assertThat(accepted.currentHead()).isFalse();
        assertThat(accepted.manifest().revision().provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        String manifest=accepted.manifest().sha256();
        String path="/"+BUCKET+"/"+accepted.manifest().revision().objectKey();
        String version=accepted.manifest().revision().versionId();
        var stored=wire.historicalObject(path,version).orElseThrow();
        assertThat(stored.sha256()).isEqualTo(manifest);
        assertThat((long)stored.bytes()).isEqualTo(accepted.manifest().revision().sizeBytes());
        var expected = ManagedBlobQualificationMain.mediaBytes(0);
        int start = wire.requests().size();
        try (var client = processes.coordinatorClientBuilder().build()) {
            var media = client.mediaRef(CATALOG, "default", ManagedBlobQualificationMain.TABLE,
                    "payload", 2, 0, java.util.Map.of(), Duration.ofSeconds(45)).orElseThrow();
            assertThat(media.manifestSha256()).isEqualTo(manifest);
            assertThat(media.size()).isEqualTo(expected.length);
            int beforeEof = wire.requests().size();
            assertThat(media.readAt(media.size(), 0)).isEmpty();
            manifestReads(wire, beforeEof, path, version);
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

    private static void verifyOriginal(IndependentLocalProcesses processes, Path directory,
            ManagedBlobQualificationMain.InitialOss initial,
            OssVersionedObjectFixture wire, long version) throws Exception {
        var original = OriginalBlobAdmissionEvidence.read(processes, initial.executionId());
        var committed = original.receipt();
        assertThat(committed.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(committed.sourceKind())
                .isEqualTo(org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_ACCEPT);
        assertThat(committed.fingerprint()).isEqualTo(initial.fingerprint());
        assertThat(committed.expectedHead()).isEqualTo(version);
        assertThat(committed.committedHead()).isEqualTo(version + 1);
        assertThat(original.base()).isEqualTo(version - 1);
        var exact = processes.stageAuthority().acceptedBlob(CATALOG, ManagedBlobQualificationMain.TABLE, version,
                initial.executionId(), initial.fingerprint());
        assertThat(exact.rows()).isEqualTo(version);
        assertThat(committed.table()).isEqualTo(processes.lance(CATALOG, "default", ManagedBlobQualificationMain.TABLE).table());
        var stage=OriginalBlobStageWitness.read(directory,processes,CATALOG,ManagedBlobQualificationMain.TABLE,
                initial.executionId(),initial.fingerprint(),version);
        assertThat(stage.result().getRows()).isEqualTo(version);
        verifyMembers(stage,wire);
    }

    private static void verifyHeldMedia(IndependentLocalProcesses processes, ManagedBlobQualificationMain.OssHeldGenerations generations,
            OssVersionedObjectFixture wire) throws Exception {
        var referenced = generations.referenced();
        var entry = OriginalBlobAdmissionEvidence.read(processes, referenced.executionId());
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
        PublishedLanceSchemaOracle.verifyOriginalMediaHold(processes,CATALOG,"default",ManagedBlobQualificationMain.TABLE,
                generations.appended().fingerprint(),referenced.executionId());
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

    private static void verifyMembers(OriginalBlobStageWitness stage, OssVersionedObjectFixture wire) throws Exception {
        for(var member:stage.members()) {
            var r=org.pangrova.protocol.storage.ObjectRevisionCodec.decode(member.getRevision());
            assertThat(r.provider()).isEqualTo(org.pangrova.common.enums.StorageType.OSS);
            String path="/"+BUCKET+"/"+r.objectKey();
            var stored=wire.historicalObject(path,r.versionId()).orElseThrow();
            assertThat((long)stored.bytes()).isEqualTo(r.sizeBytes());
            assertThat(stored.sha256()).isEqualTo(OriginalBlobStageWitness.hex(member.getContentSha256().getDigest()));
            var calls=wire.requests().stream().filter(call->call.path().equals(path)).toList();
            assertThat(calls.stream().filter(call->call.method().equals("PUT"))).hasSize(1);
            assertThat(calls.stream().filter(call->call.method().equals("HEAD")
                    && ("versionId="+r.versionId()).equals(call.query())).count()).isGreaterThanOrEqualTo(2);
            assertThat(calls.stream().anyMatch(call->call.method().equals("GET")
                    && ("versionId="+r.versionId()).equals(call.query())&&call.bytes()>0)).isTrue();
        }
    }
}
