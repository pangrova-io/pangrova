package org.pangrova.testing.integration.e2e.speculation;

import java.util.Set;
import java.util.Map;
import java.util.HashSet;
import java.util.HexFormat;
import java.security.MessageDigest;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.json.JsonMapperFactory;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.worker.function.NativeFunctionConfig;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Public Stage/import/SQL/Flight through independent production services and real versioned MinIO. */
@E2ETest
@Tag("multimodal-storage")
@Tag("native-runtime-owner")
class IndependentStageStoragePilotE2ETest extends ContainerTestBase {
    private record Deployment(java.util.UUID stageId, java.util.UUID destinationId) {}

    private static Deployment deploy(IndependentStageStorage storage, IndependentLocalProcesses processes)
            throws Exception {
        processes.allowCatalog("lance_pilot");
        processes.configureStageStorage(storage);
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", ResultProtocol.GRPC_TLS);
        processes.startSecondWorker();
        assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
        var db = processes.metadataDataSource();
        var profiles = new JdbcStorageProfileRegistry(db);
        assertThat(profiles.createIfAbsent(storage.sourceProfile())).isTrue();
        var grants = new JdbcGrantStore(db);
        for (Privilege privilege : Set.of(Privilege.READ_STORAGE_PROFILE, Privilege.VIEW_STORAGE_PROFILE)) {
            grants.addGrant(PrivilegeGrant.of("spec_process_operator", privilege, "STORAGE_PROFILE",
                    IndependentStageStorage.PROFILE, null, null, null));
        }
        processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'",
                ResultProtocol.GRPC_TLS);
        var stage = new JdbcFileSpaceRegistry(db).find(FileSpaceType.STAGE,
                "spec_catalog", "default", "landing").orElseThrow();
        processes.command("CREATE CATALOG lance_pilot WITH ('connector'='lance','warehouse'='"
                + processes.warehouse().resolve("lance").toString().replace("'", "''") + "')",
                ResultProtocol.GRPC_TLS);
        processes.command("CREATE SCHEMA IF NOT EXISTS lance_pilot.default", ResultProtocol.GRPC_TLS);
        processes.command("CREATE TABLE lance_pilot.default.imported (attachment FILE MANAGED)",
                ResultProtocol.GRPC_TLS);
        var destination = new JdbcTableControlStore(db).find("lance_pilot", "default", "imported")
                .orElseThrow();
        return new Deployment(stage.id(), destination.tableId());
    }

    @Test
    void synchronizedRgbdObservationsReachLanceRetrieval(@org.junit.jupiter.api.io.TempDir
            java.nio.file.Path directory) throws Exception {
        try (var storage = new IndependentStageStorage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.configureLocalMaterializedArtifactRoot();
                deploy(storage, processes);
                RgbdEpisodeFixture.publish(processes, directory);
                processes.verifyRgbdObservations();
                String drive = System.getProperty("pangrova.e2e.rgbd.drive");
                if (drive != null) {
                    var capture = java.nio.file.Path.of(drive).toRealPath();
                    RgbdEpisodeFixture.publishDrive(processes, capture);
                    processes.verifyCapturedDrive(capture);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "RGB-D diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void originalPrivateNativeWorkerPublishesAndReplaysTheSameFileSnapshot(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        try (var storage = IndependentStageStorage.frozenStage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                IndependentFrozenStageNativePublication.exercise(directory, storage, processes);
                storage.requireExactTraffic();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Private Native Stage diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void originalHeldStageFileAppendsOnlyToAcceptedTypedExtent(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        try (var storage = IndependentStageStorage.frozenStage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                IndependentFrozenStageNativePublication.exerciseTypedFile(directory, storage, processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Typed retained FILE diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void jdbcImportsAnExactWorkerVersionAndVerifiesTheManagedObject(@org.junit.jupiter.api.io.TempDir
            java.nio.file.Path directory) throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                var deployment = deploy(storage, processes);
                var payload = "jdbc-exact-stage-data".repeat(8192).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                var digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
                var source = java.nio.file.Files.write(directory.resolve("input.bin"), payload);
                var space = new FileSpace(FileSpaceKind.STAGE, "spec_catalog", "default", "landing");
                var location = new FileLocation(space, "jdbc/input.bin");
                try (var connection = processes.openJdbc()) {
                    var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
                    try (var files = jdbc.files(processes.fileTransportConfig())) {
                        var version = files.putFile(location, source, payload.length);
                        assertThat(files.stat(location).version()).isEqualTo(version.version());
                        var stored = storage.objects().listObjectVersionsPaginator(request -> request
                                .bucket(storage.sourceBucket()).prefix("input/")).versions().stream().toList();
                        assertThat(stored).hasSize(1);
                        assertThat(stored.get(0).versionId()).isEqualTo(version.version());
                        assertThat(exactDigest(storage, storage.sourceBucket(), stored.get(0))).isEqualTo(digest);
                        try (var reader = files.openRange(version, 65530, 65558)) {
                            var window = new java.io.ByteArrayOutputStream();
                            reader.transferTo(window);
                            assertThat(window.toByteArray()).isEqualTo(java.util.Arrays.copyOfRange(payload, 65530, 65558));
                        }
                        var imports = jdbc.stageImports();
                        var id = java.util.UUID.randomUUID();
                        var selected = new StageSourceSelection.Source(location.path(), version.version(), version.size());
                        var request = new StageImportRequest(id, deployment.stageId(), deployment.destinationId(),
                                StageSourceSelection.expectedExact(java.util.List.of(selected)));
                        assertThat(imports.submitImport(request).importId()).isEqualTo(id);
                        var terminal = imports.await(id, java.time.Duration.ofSeconds(90));
                        assertThat(terminal.state()).as("Stage receipt %s", terminal).isEqualTo(StageImportState.PUBLISHED);
                        // A newer object must not turn a previously issued current-object condition into a historical grant.
                        var replacement = new byte[payload.length];
                        var replaced = storage.objects().putObject(builder -> builder.bucket(storage.sourceBucket())
                                .key(stored.get(0).key()), software.amazon.awssdk.core.sync.RequestBody.fromBytes(
                                        replacement));
                        assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(version.version());
                        assertThat(files.stat(location).version()).isEqualTo(replaced.versionId());
                        // Governed-path baseline for the process harness; this is not private Native qualification.
                        long originalCoordinator = processes.coordinatorPid();
                        processes.restartStageCoordinatorKeepingWorkers(() -> {});
                        assertThat(processes.coordinatorPid()).isNotEqualTo(originalCoordinator);
                        try (var replayConnection = processes.openJdbc()) {
                            var restarted = replayConnection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
                            try (var reopenedFiles = restarted.files(processes.fileTransportConfig())) {
                                assertThatThrownBy(() -> reopenedFiles.openRange(version, 65530, 65558))
                                        .isInstanceOfSatisfying(PangrovaProtocolException.class,
                                                failure -> assertThat(failure.httpStatusCode()).isEqualTo(412));
                                var latest = reopenedFiles.stat(location);
                                assertThat(latest.version()).isEqualTo(replaced.versionId());
                                try (var reader = reopenedFiles.openRange(latest, 65530, 65558)) {
                                    var window = new java.io.ByteArrayOutputStream();
                                    reader.transferTo(window);
                                    assertThat(window.toByteArray()).isEqualTo(
                                            java.util.Arrays.copyOfRange(replacement, 65530, 65558));
                                }
                            }
                            var replay = restarted.stageImports();
                            assertThat(replay.submitImport(request).importId()).isEqualTo(id);
                            assertThat(replay.await(id, java.time.Duration.ofSeconds(90))).isEqualTo(terminal);
                        }
                        assertThat(imports.sources(id, 1)).singleElement().satisfies(row -> {
                            assertThat(row.relativePath()).isEqualTo(location.path());
                            assertThat(row.contentSha256()).isEqualTo(digest);
                        });
                        org.slf4j.LoggerFactory.getLogger(IndependentStageStoragePilotE2ETest.class)
                                .info("JDBC Stage import={} version={} manifest={} payload={}",
                                        id, version.version(), terminal.manifestSha256(), digest);
                    }
                    requireConditionalStageRemoval(storage, connection);
                    requireExactSelectionBesideDirectory(storage, connection, processes);
                    try (var statement = jdbc.createStatement();
                            var rows = statement.executeQuery("SELECT COUNT(*) FROM lance_pilot.default.imported")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isOne();
                        assertThat(rows.next()).isFalse();
                    }
                }
                var managed = storage.objects().listObjectVersionsPaginator(request -> request
                        .bucket(storage.managedBucket()).prefix("managed-file/")).versions().stream().toList();
                assertThat(managed).hasSize(1);
                assertThat(exactDigest(storage, storage.managedBucket(), managed.get(0))).isEqualTo(digest);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "JDBC Stage diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void requireExactSelectionBesideDirectory(IndependentStageStorage storage,
            java.sql.Connection connection, IndependentLocalProcesses processes) throws Exception {
        var client = storage.objects();
        String bucket = storage.sourceBucket();
        String key = "input/mixed/item.bin";
        String child = key + "/child.bin";
        String stage = "@spec_catalog.default.landing/mixed/item.bin";
        var object = client.putObject(request -> request.bucket(bucket).key(key),
                software.amazon.awssdk.core.sync.RequestBody.fromString("exact"));
        var nested = client.putObject(request -> request.bucket(bucket).key(child),
                software.amazon.awssdk.core.sync.RequestBody.fromString("retained-child"));
        // MinIO hides descendants from LIST while an object occupies their prefix.
        // Direct GET proves the child exists before the exact removal.
        assertThat(client.getObjectAsBytes(request -> request.bucket(bucket).key(child)).asUtf8String())
                .isEqualTo("retained-child");
        assertThat(object.versionId()).isNotBlank();
        assertThat(nested.versionId()).isNotBlank();
        requireStageClients(processes, stage);
        try (var statement = connection.createStatement()) {
            try (var rows = statement.executeQuery("LIST " + stage)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(stage);
                assertThat(rows.getLong(2)).isEqualTo(5);
                assertThat(rows.next()).isFalse();
            }
            try (var rows = statement.executeQuery("REMOVE " + stage)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(stage);
                assertThat(rows.getString(2)).isEqualTo("removed");
                assertThat(rows.next()).isFalse();
            }
            try (var rows = statement.executeQuery("LIST " + stage + "/")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(stage + "/child.bin");
                assertThat(rows.next()).isFalse();
            }
            try (var rows = statement.executeQuery("REMOVE " + stage)) {
                assertThat(rows.next()).isFalse();
            }
        }
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledStageSelection(java.nio.file.Path.of(python), stage + "/child.bin");
        var remaining = client.listObjectVersions(request -> request.bucket(bucket).prefix(key));
        assertThat(remaining.deleteMarkers()).isEmpty();
        assertThat(remaining.versions()).singleElement().satisfies(version -> {
            assertThat(version.key()).isEqualTo(child);
            assertThat(version.versionId()).isEqualTo(nested.versionId());
        });
        assertThat(client.getObjectAsBytes(request -> request.bucket(bucket).key(child)).asUtf8String())
                .isEqualTo("retained-child");
        org.slf4j.LoggerFactory.getLogger(IndependentStageStoragePilotE2ETest.class)
                .info("Stage exact REMOVE removed={} child={}", object.versionId(), nested.versionId());
    }

    private static void requireStageClients(IndependentLocalProcesses processes, String stage) throws Exception {
        long deadline = System.currentTimeMillis() + java.time.Duration.ofMinutes(1).toMillis();
        try (var http = processes.coordinatorClientBuilder().build()) {
            var query = http.beginQuery("LIST " + stage, java.util.List.of(), Map.of());
            try (var cursor = http.openResult(ProcessQueryResults.awaitResult(query, deadline), deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(stage);
                assertThat(cursor.value(1)).isEqualTo(5L);
                assertThat(cursor.next()).isFalse();
            }
            var cli = processes.query("LIST " + stage, ResultProtocol.GRPC_TLS);
            assertThat(IndependentLocalProcesses.outputRows(cli.output())).singleElement().satisfies(row ->
                    assertThat(row).startsWith(stage, "5"));
            org.slf4j.LoggerFactory.getLogger(IndependentStageStoragePilotE2ETest.class)
                    .info("Stage LIST HTTP={} CLI={}", query.submission().queryId(), cli.queryId());
        }
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledStageSelection(java.nio.file.Path.of(python), stage);
    }

    private static void requireConditionalStageRemoval(IndependentStageStorage storage, java.sql.Connection connection)
            throws Exception {
        var client = storage.objects();
        var bucket = storage.sourceBucket();
        String key = "input/remove/sample.bin";
        var first = client.putObject(request -> request.bucket(bucket).key(key),
                software.amazon.awssdk.core.sync.RequestBody.fromString("kept-prior-version"));
        var current = client.putObject(request -> request.bucket(bucket).key(key),
                software.amazon.awssdk.core.sync.RequestBody.fromString("remove-current-version"));
        assertThat(current.versionId()).isNotBlank().isNotEqualTo(first.versionId());
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "REMOVE @spec_catalog.default.landing/remove/ PATTERN = '.*[.]bin'")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("@spec_catalog.default.landing/remove/sample.bin");
            assertThat(rows.getString(2)).isEqualTo("removed");
            assertThat(rows.next()).isFalse();
        }
        var after = client.listObjectVersions(request -> request.bucket(bucket).prefix(key));
        assertThat(after.deleteMarkers()).isEmpty();
        assertThat(after.versions()).singleElement().satisfies(version -> {
            assertThat(version.isLatest()).isTrue();
            assertThat(version.versionId()).isEqualTo(first.versionId());
        });
        assertThat(client.getObjectAsBytes(request -> request.bucket(bucket).key(key)).asUtf8String())
                .isEqualTo("kept-prior-version");
        org.slf4j.LoggerFactory.getLogger(IndependentStageStoragePilotE2ETest.class)
                .info("Stage REMOVE retained={} removed={}", first.versionId(), current.versionId());
    }

    @Test
    void installedPythonMulticorpusPilotPreservesExactVersionedBytesAndManagedRows() throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = new IndependentLocalProcesses()) {
            try {
                var deployment = deploy(storage, processes);
                var evidence = processes.runStageStoragePilot(deployment.stageId(), deployment.destinationId());
                // A fresh SDK exercised real Stage and SQL paths; verify provider receipts independently.
                var versions = storage.objects().listObjectVersionsPaginator(request -> request
                        .bucket(storage.sourceBucket()).prefix("input/")).versions().stream().toList();
                assertThat(versions).hasSize(8).allSatisfy(version ->
                        assertThat(version.versionId()).isNotBlank().isNotEqualTo("null"));
                var managed = storage.objects().listObjectVersionsPaginator(request -> request
                        .bucket(storage.managedBucket()).prefix("managed-file/")).versions().stream().toList();
                assertThat(managed).hasSize(8).allSatisfy(version ->
                        assertThat(version.versionId()).isNotBlank().isNotEqualTo("null"));
                var sourceDigests = new HashSet<String>();
                for (var version : versions) sourceDigests.add(exactDigest(storage, storage.sourceBucket(), version));
                var managedDigests = new HashSet<String>();
                for (var version : managed) {
                    String digest = exactDigest(storage, storage.managedBucket(), version);
                    assertThat(version.key()).endsWith("/" + digest);
                    managedDigests.add(digest);
                }
                assertThat(sourceDigests).hasSize(8).containsExactlyInAnyOrderElementsOf(managedDigests);
                JsonMapperFactory.shared().writeValue(evidence.resolve("provider.json").toFile(), Map.of(
                        "sourceVersions", versions.size(), "managedVersions", managed.size(),
                        "sourceBytes", versions.stream().mapToLong(version -> version.size()).sum(),
                        "managedBytes", managed.stream().mapToLong(version -> version.size()).sum(),
                        "sourceVersioning", "Enabled", "managedVersioning", "Enabled",
                        "exactVersionDigestsMatch", true));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Stage pilot diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String exactDigest(IndependentStageStorage storage, String bucket, ObjectVersion version)
            throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        long bytes = 0;
        try (var input = storage.objects().getObject(request -> request.bucket(bucket).key(version.key())
                .versionId(version.versionId()))) {
            assertThat(input.response().versionId()).isEqualTo(version.versionId());
            byte[] buffer = new byte[64 * 1024];
            int count;
            while ((count = input.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
                bytes = Math.addExact(bytes, count);
            }
        }
        assertThat(bytes).isEqualTo(version.size());
        return HexFormat.of().formatHex(digest.digest());
    }

}
