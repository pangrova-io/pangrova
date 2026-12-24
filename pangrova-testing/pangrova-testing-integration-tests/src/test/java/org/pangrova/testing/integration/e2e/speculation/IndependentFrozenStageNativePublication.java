package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.client.stage.StageImportStatus;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.server.coordinator.bootstrap.TrustedExactStageRelease;
import org.pangrova.testing.integration.control.file.FrozenStagePublicationAssertions;
import software.amazon.awssdk.core.sync.RequestBody;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Candidate qualification of the original private Stage owner; never issues production acceptance. */
final class IndependentFrozenStageNativePublication {
    private static final String CATALOG = "lance_frozen_stage";
    private static final String TABLE = "imported";
    private static final String COLUMN = "attachment";
    private static final Duration TIMEOUT = Duration.ofMinutes(3);

    private IndependentFrozenStageNativePublication() {}

    static void exercise(Path root, IndependentStageStorage storage, IndependentLocalProcesses processes)
            throws Exception {
        exercise(root, storage, processes, false);
    }

    static void exercise(Path root, IndependentStageStorage storage, IndependentLocalProcesses processes,
            boolean managedDataset) throws Exception {
        if (managedDataset) processes.enableRetainedExternalMediaQualification();
        processes.enableSecondTenant();
        processes.enableInsertOnlyWriter(CATALOG, "records");
        processes.allowCatalog(CATALOG, "default");
        processes.configureStageStorage(storage);
        processes.enableOrdinaryWriteReceipts();
        if (!managedDataset) processes.enableBlobExtentFixtureWorkers();
        processes.startCoordinatorAndFirstWorker();
        if (!managedDataset) processes.startSecondWorker();
        processes.enrollOrdinaryWorkers();
        var destination = createSources(storage, processes);
        if (!managedDataset) {
            // The legacy governed FILE source is independent of its managed Blob target.
            // Freeze the target's actual zero-version source before any new P2 write.
            processes.command("CREATE TABLE " + CATALOG
                    + ".default.records (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                    + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')",
                    ResultProtocol.GRPC_TLS);
            var report = root.resolve("allocated-replay-copy-target.json");
            var cohort = IndependentLancePartitionDatasetE2ETest.originalGenesisFixtureCohort(
                    processes.metadataDataSource(), CATALOG, storage.directEndpoint(), true, report);
            processes.enrollBlobExtentFixture(cohort, report);
        }
        var enrollment = enrollFrozenStage(root, storage, processes, destination, !managedDataset);
        var scope = enrollment.scope();
        var worker = enrollment.worker();
        long bootstrapCoordinator = processes.coordinatorPid();
        processes.bootCanonicalFrozenStageCoordinator(root);
        assertThat(processes.coordinatorPid()).isNotEqualTo(bootstrapCoordinator);
        assertThat(processes.stageWorkerRegistration().workerExecutionIdentity())
                .isEqualTo(worker.workerExecutionIdentity());
        assertThat(processes.query("SELECT 42", ResultProtocol.GRPC_TLS).output()).contains("42");

        // Cross a provider window and the managed Blob inline threshold.
        byte[] input = new byte[128 * 1024 + 5];
        for (int i = 0; i < input.length; i++) input[i] = (byte) (i * 73 + 4);
        String key = "media.bin";
        var uploaded = storage.objects().putObject(builder -> builder.bucket(storage.sourceBucket())
                .key("input/" + key).contentType("application/octet-stream"), RequestBody.fromBytes(input));
        assertThat(uploaded.versionId()).isNotBlank();
        var request = new StageImportRequest(UUID.randomUUID(), destination.stageId(), destination.tableId(),
                StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source(key, uploaded.versionId(), (long) input.length))));
        var db = processes.metadataDataSource();
        FrozenStageTerminalGate.Snapshot beforeTerminal;
        OutputObjects outputBeforeTerminal;
        try (var gate = FrozenStageTerminalGate.install(db, request.importId())) {
            var pending = root.resolve("request.pending");
            JsonMapperFactory.shared().writeValue(pending.toFile(), request);
            Files.move(pending, root.resolve("request.json"), StandardCopyOption.ATOMIC_MOVE);
            // The first admission must be through the installed JDBC client and the production main.
            // The subsequent embedded restart independently replays that same request.
            try (var connection = processes.openJdbc()) {
                var imports = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).stageImports();
                assertThat(imports.submitImport(request).importId()).isEqualTo(request.importId());
            }
            beforeTerminal = gate.awaitCommittedBeforeTerminal(TIMEOUT);
            outputBeforeTerminal = observeOutputObjects(storage);
            // Kill, rather than drain, the Coordinator while only its terminal UPDATE is blocked.
            long crashedCoordinator = processes.coordinatorPid();
            processes.restartWithFrozenStageQualification(root, gate::release);
            assertThat(processes.coordinatorPid()).isNotEqualTo(crashedCoordinator);
            awaitSubmission(processes, root);
        }
        var jobs = new JdbcStageImportJobStore(db,
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence());
        Awaitility.await("original private Native FILE publication").atMost(TIMEOUT).until(() ->
                jobs.find(request.importId(), ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER)
                        .flatMap(StageImportJobStore.Job::terminal).isPresent());
        var job = jobs.find(request.importId(), ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER);
        assertThat(job.orElseThrow().terminal()).contains(StageImportTerminal.PUBLISHED);
        // The client exposes the admitted source manifest. The Native child publishes a
        // separate output manifest, verified against the SDK snapshot and PG below.
        var admitted = job.orElseThrow().manifest().orElseThrow();
        var source = admitted.sources().get(0);
        assertThat(source.immutableVersion()).isEqualTo(uploaded.versionId());
        StageImportStatus observed;
        try (var connection = processes.openJdbc()) {
            var imports = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).stageImports();
            observed = imports.status(request.importId());
            assertThat(observed.state()).isEqualTo(StageImportState.PUBLISHED);
            assertThat(observed.manifestSha256()).isEqualTo(admitted.sha256());
            assertThat(imports.submitImport(request)).isEqualTo(observed);
            assertThat(imports.sources(request.importId(), 1)).singleElement().satisfies(row -> {
                assertThat(row.relativePath()).isEqualTo(key);
                assertThat(row.sourceSha256()).isEqualTo(source.sha256());
                assertThat(row.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(input));
                assertThat(row.sizeBytes()).isEqualTo((long) input.length);
            });
        }
        var first = FrozenStagePublicationAssertions.observePublished(db, request.importId(),
                ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER);
        assertThat(first.version()).isEqualTo(beforeTerminal.version());
        assertThat(first.manifestSha256()).isEqualTo(beforeTerminal.manifestSha256());
        assertThat(first.fingerprint()).isEqualTo(beforeTerminal.fingerprint());
        assertThat(observeOutputObjects(storage)).isEqualTo(outputBeforeTerminal);
        assertThat(first.nativeClaim().workerId()).isEqualTo(worker.workerId());
        assertThat(first.nativeClaim().workerIncarnationId().toString())
                .isEqualTo(worker.workerExecutionIdentity().incarnationId());
        requireExactBytes(storage, scope, input, first);
        PublishedLanceSchemaOracle.verifyStageFile(db, CATALOG, TABLE, COLUMN, storage,
                root.resolve("initial-stage-snapshot"), first);
        var objectsBeforeRestart = observeOutputObjects(storage);
        // After discovery and publication, a normal update must not change the exact version on replay.
        byte[] updatedInput = input.clone();
        updatedInput[0] ^= 1;
        updatedInput[65_536] ^= 2;
        updatedInput[updatedInput.length - 1] ^= 4;
        var updated = storage.objects().putObject(builder -> builder.bucket(storage.sourceBucket())
                .key("input/" + key).contentType("application/octet-stream"), RequestBody.fromBytes(updatedInput));
        assertThat(updated.versionId()).isNotBlank().isNotEqualTo(uploaded.versionId());
        assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.sourceBucket())
                .key("input/" + key)).asByteArray()).containsExactly(updatedInput);
        assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.sourceBucket())
                .key("input/" + key).versionId(uploaded.versionId())).asByteArray()).containsExactly(input);
        // The newest version is a valid source in its own right, but cannot replace this import's frozen selection.
        var changedVersionReplay = new StageImportRequest(request.importId(), request.stageId(),
                request.destinationTableId(), StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source(key, updated.versionId(), (long) updatedInput.length))));
        Path conflictPending = root.resolve("replay-different-version.pending");
        JsonMapperFactory.shared().writeValue(conflictPending.toFile(), changedVersionReplay);
        Files.move(conflictPending, root.resolve(FrozenStageCoordinatorFixtureMain.REPLAY_DIFFERENT_VERSION),
                StandardCopyOption.ATOMIC_MOVE);
        long previousCoordinator = processes.coordinatorPid();
        processes.restartWithFrozenStageQualification(root);
        assertThat(processes.coordinatorPid()).isNotEqualTo(previousCoordinator);
        awaitSubmission(processes, root);
        var registeredAfterReplay = processes.stageWorkerRegistration();
        assertThat(registeredAfterReplay.workerId()).isEqualTo(worker.workerId());
        assertThat(registeredAfterReplay.workerExecutionIdentity()).isEqualTo(worker.workerExecutionIdentity());
        var replay = FrozenStagePublicationAssertions.observePublished(db, request.importId(),
                ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER);
        assertThat(replay).isEqualTo(first);
        // The landing key now has a different head. All public clients must identify the original version.
        var cli = processes.cliReceipt(List.of("--stage-import-action", "status",
                "--stage-import-id", request.importId().toString()), false);
        assertThat(JsonMapperFactory.shared().treeToValue(cli, StageImportStatus.class)).isEqualTo(observed);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var page = client.stageImports().sourcePage(request.importId(), 0, 1);
            assertThat(page.status()).isEqualTo(observed);
            assertThat(page.nextOffset()).isNull();
            assertThat(page.sources()).singleElement().satisfies(row -> {
                assertThat(row.relativePath()).isEqualTo(key);
                assertThat(row.sourceSha256()).isEqualTo(source.sha256());
                assertThat(row.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(input));
                assertThat(row.sizeBytes()).isEqualTo((long) input.length);
            });
        }
        processes.verifyInstalledStagePublication(request.importId(), admitted.sha256(), key,
                source.sha256(), Sha256Digests.sha256Hex(input), input.length);
        assertThat(FrozenStagePublicationAssertions.observePublished(db, request.importId(),
                ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER)).isEqualTo(first);
        requireExactBytes(storage, scope, input, replay);
        var reference = PublishedLanceSchemaOracle.verifyStageFile(db, CATALOG, TABLE, COLUMN, storage,
                root.resolve("reopened-stage-snapshot"), replay);
        assertThat(observeOutputObjects(storage)).isEqualTo(objectsBeforeRestart);
        if (managedDataset) {
            IndependentManagedStageDatasetAssertion.verify(root, storage, processes, CATALOG, TABLE, replay, reference);
            return;
        }
        FrozenStageRetirementAssertions.exercise(storage, processes, request, reference.publicationId(),
                input, updatedInput);
        requireExactBytes(storage, scope, input, replay);
        // Both copy paths must reopen the historical FILE even after a newer import and physical retirement.
        copyRetainedFile(root, storage, processes, replay, reference, input, updatedInput);
    }

    private record FrozenStageEnrollment(String scope,
            org.pangrova.protocol.rest.worker.WorkerRegistrationRequest worker) {}

    private static FrozenStageEnrollment enrollFrozenStage(Path root, IndependentStageStorage storage,
            IndependentLocalProcesses processes, Destination destination, boolean secondWorkerStarted) throws Exception {
        var registration = processes.stageWorkerRegistration();
        assertThat(registration.copyTaskTlsPort()).isPositive();

        var config = new FileStorageConfig(storage.workerProperties(root.resolve("scope-only")));
        String scope = BlobStorageFactory.requireExactManagedLocation(config.providerProperties(),
                ServiceLoader.load(BlobStorageFactory.class)).revisionScopeSha256();
        var cohort = TrustedExactStageRelease.nativeChildTargetScope(scope, destination.target());
        var prepare = fixtureObservation(root, "preparation", scope, registration);
        var read = fixtureObservation(root, "read", scope, registration);
        var child = fixtureObservation(root, "native-child", cohort, registration);
        var retained = fixtureObservation(root, "retained-file", scope, registration);
        fixtureObservation(root, "displaced-retirement", scope, registration);
        processes.writeFrozenStageBundles(root, prepare, read, child, retained, scope, cohort);
        var generation = UUID.randomUUID();
        var keys = new FileCapabilityKeys(generation, Map.of(generation,
                SecretReference.of("ENV", "PANGROVA_E2E_FILE_CAPABILITY_KEY")));
        var worker = processes.bindFrozenStageWorkers(root, keys, 1, 1 << 20);
        // Only the first process holds the signed FILE role. The managed Blob write
        // also needs an independent process to verify its published members.
        if (!secondWorkerStarted) processes.startSecondWorker();
        processes.enrollOrdinaryWorkers();
        return new FrozenStageEnrollment(scope, worker);
    }

    /** Actual ordinary Stage FILE -> already accepted typed target, with independently signed original roles. */
    static void exerciseTypedFile(Path root, IndependentStageStorage storage, IndependentLocalProcesses processes)
            throws Exception {
        processes.enableSecondTenant();
        processes.enableInsertOnlyWriter(CATALOG, "records");
        processes.allowCatalog(CATALOG, "default");
        processes.configureStageStorage(storage);
        processes.enableOrdinaryWriteReceipts();
        processes.enableBlobExtentFixtureWorkers();
        processes.startCoordinatorAndFirstWorker();
        processes.startSecondWorker();
        processes.enrollOrdinaryWorkers();
        var destination = createSources(storage, processes);
        var db = processes.metadataDataSource();
        var flight = ResultProtocol.GRPC_TLS;
        String table = CATALOG + ".default.records";
        processes.command("CREATE TABLE " + table + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", flight);
        Path report = root.resolve("allocated-original-target.json");
        String cohort = IndependentLancePartitionDatasetE2ETest.originalGenesisFixtureCohort(
                db, CATALOG, storage.directEndpoint(), true, report);
        // Enroll both extent workers first. The FILE role then binds the actual replacement
        // first Worker without restarting the independent extent observer.
        processes.enrollBlobExtentFixture(cohort, report);
        var enrollment = enrollFrozenStage(root, storage, processes, destination, true);
        processes.bootCanonicalFrozenStageCoordinator(root);
        assertThat(processes.stageWorkerRegistration().workerExecutionIdentity())
                .isEqualTo(enrollment.worker().workerExecutionIdentity());
        OriginalBlobAdmissionEvidence.install(db);
        processes.command("INSERT INTO " + table + " SELECT CAST(101 AS BIGINT), "
                + "ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))", flight);
        var first = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 1);
        var firstRoot = IndependentLancePartitionDatasetE2ETest.requireDirectGenesisFixture(db, first.membershipId());
        IndependentLancePartitionDatasetE2ETest.requireExactExtentFixtureObjects(
                db, first.membershipId(), storage.objects(), storage.managedBucket(), true);
        IndependentLancePartitionDatasetE2ETest.requireExtentIndependentObservation(db, first.membershipId());

        byte[] input = new byte[128 * 1024 + 5];
        for (int i = 0; i < input.length; i++) input[i] = (byte) (i * 73 + 4);
        String key = "typed-source.bin";
        var uploaded = storage.objects().putObject(builder -> builder.bucket(storage.sourceBucket())
                .key("input/" + key).contentType("application/octet-stream"), RequestBody.fromBytes(input));
        assertThat(uploaded.versionId()).isNotBlank();
        var request = new StageImportRequest(UUID.randomUUID(), destination.stageId(), destination.tableId(),
                StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source(key, uploaded.versionId(), (long) input.length))));
        try (var connection = processes.openJdbc()) {
            var imports = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).stageImports();
            assertThat(imports.submitImport(request).importId()).isEqualTo(request.importId());
            assertThat(imports.await(request.importId(), TIMEOUT).state()).isEqualTo(StageImportState.PUBLISHED);
            assertThat(imports.sources(request.importId(), 1)).singleElement().satisfies(row -> {
                assertThat(row.sizeBytes()).isEqualTo((long) input.length);
                assertThat(row.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(input));
            });
        }
        var source = FrozenStagePublicationAssertions.observePublished(db, request.importId(),
                ProcessSecurityAuthority.TENANT, ProcessSecurityAuthority.USER);
        requireExactBytes(storage, enrollment.scope(), input, source);
        var reference = PublishedLanceSchemaOracle.verifyStageFile(db, CATALOG, TABLE, COLUMN, storage,
                root.resolve("original-file-snapshot"), source);
        var member = source.sources().get(0);
        byte[] replacement = input.clone();
        replacement[65_536] ^= 7;
        var shadow = storage.objects().putObject(builder -> builder.bucket(storage.managedBucket())
                .key(member.key()).contentType(reference.mimeType()), RequestBody.fromBytes(replacement));
        assertThat(shadow.versionId()).isNotBlank().isNotEqualTo(member.version());
        assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.managedBucket())
                .key(member.key())).asByteArray()).containsExactly(replacement);
        requireExactBytes(storage, enrollment.scope(), input, source);

        String prefix = "INSERT INTO " + table + " SELECT CAST(303 AS BIGINT), BLOB_SLICE('"
                + CATALOG + ".default." + TABLE + "', '" + COLUMN + "', ";
        String sql = prefix + source.version() + ", '" + reference.publicationId() + "')";
        long pins = filePins(db, source.fingerprint());
        assertThat(processes.executeSql(prefix + (source.version() + 1) + ", '"
                + reference.publicationId() + "')", flight).exitCode()).isNotZero();
        assertThat(filePins(db, source.fingerprint())).isEqualTo(pins);
        var command = processes.command(sql, flight);
        Awaitility.await("typed original held FILE and drained source pin").atMost(TIMEOUT)
                .until(() -> PublishedLanceSchemaOracle.retainedFileCommitted(
                        db, command.queryId(), source.fingerprint()));
        var write = PublishedLanceSchemaOracle.requireOriginalHeldFileCopy(db, source, command.queryId(), input);
        assertThat(write.getBaseSnapshot().getMembershipId()).isEqualTo(first.membershipId());
        var second = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 2);
        IndependentLancePartitionDatasetE2ETest.requireExtentFixtureRowCount(
                db, second.membershipId(), first.membershipId(), 2, true);
        IndependentLancePartitionDatasetE2ETest.requireExactExtentFixtureObjects(
                db, second.membershipId(), storage.objects(), storage.managedBucket(), true);
        IndependentLancePartitionDatasetE2ETest.requireExtentIndependentObservation(db, second.membershipId());
        assertThat(IndependentLancePartitionDatasetE2ETest.extentFixtureRoot(db, second.membershipId())
                .getParentPackSha256()).isEqualTo(firstRoot.getPackSha256());
        var registered = processes.stageWorkerRegistration().workerExecutionIdentity();
        long previousCoordinator = processes.coordinatorPid();
        processes.bootCanonicalFrozenStageCoordinator(root);
        assertThat(processes.coordinatorPid()).isNotEqualTo(previousCoordinator);
        assertThat(processes.stageWorkerRegistration().workerExecutionIdentity()).isEqualTo(registered);
        requireTypedFileReads(processes, input);
        rejectUnauthorizedCopies(processes, sql, reference.publicationId(), source.fingerprint());
        assertThat(IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 2)).isEqualTo(second);
        storage.requireOriginalTraffic();
    }

    private static void requireTypedFileReads(IndependentLocalProcesses processes, byte[] expected) throws Exception {
        String read = "CALL " + CATALOG + ".read_blob('default.records', 'payload', ";
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            for (int version : new int[]{1, 2}) {
                try (var row = statement.executeQuery(read + version + ", 0, 1, 2)")) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(3)).isEqualTo("/wA=");
                    assertThat(row.next()).isFalse();
                }
            }
            // Compare the entire original payload, in bounded windows deliberately crossing 64 KiB.
            var actual = new java.io.ByteArrayOutputStream();
            for (int offset = 0; offset < expected.length; offset += 8191) {
                int length = Math.min(8191, expected.length - offset);
                try (var row = statement.executeQuery(read + "2, 1, " + offset + ", " + length + ")")) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(2)).isEqualTo(expected.length);
                    actual.write(java.util.Base64.getDecoder().decode(row.getString(3)));
                    assertThat(row.next()).isFalse();
                }
            }
            assertThat(actual.toByteArray()).containsExactly(expected);
        }
        assertThat(processes.executeSql(read + "1, 1, 0, 1)", ResultProtocol.GRPC_TLS).exitCode()).isNotZero();
    }

    private static void copyRetainedFile(Path root, IndependentStageStorage storage,
            IndependentLocalProcesses processes, FrozenStagePublicationAssertions.Published source,
            org.pangrova.filesystem.api.blob.ExactManagedFileReference reference, byte[] original, byte[] replacement)
            throws Exception {
        var db = processes.metadataDataSource();
        var flight = ResultProtocol.GRPC_TLS;
        String table = CATALOG + ".default.records";
        OriginalBlobAdmissionEvidence.install(db);
        // The same-tenant writer can publish a literal to this target. The SDK checks row 101 below.
        try (var connection = processes.openInsertOnlyJdbc(); var writer = connection.createStatement()) {
            writer.execute("INSERT INTO " + table + " SELECT CAST(101 AS BIGINT), "
                    + "ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))");
        }
        var first = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 1);
        IndependentLancePartitionDatasetE2ETest.requireDirectGenesisFixture(db, first.membershipId());
        IndependentLancePartitionDatasetE2ETest.requireExactExtentFixtureObjects(
                db, first.membershipId(), storage.objects(), storage.managedBucket(), true);
        IndependentLancePartitionDatasetE2ETest.requireExtentIndependentObservation(db, first.membershipId());
        var rejected = processes.executeSql("INSERT INTO " + table + " SELECT CAST(202 AS BIGINT), "
                + "ROW(data => CAST(NULL AS VARBINARY), uri => 's3://unbound/object')", flight);
        assertThat(rejected.exitCode()).isNotZero();

        // Replace the *managed* object too, not just the landing-stage object.
        // A head/latest lookup would silently produce a different value of equal length.
        var member = source.sources().get(0);
        var shadow = storage.objects().putObject(builder -> builder.bucket(storage.managedBucket())
                .key(member.key()).contentType(reference.mimeType()), RequestBody.fromBytes(replacement));
        assertThat(shadow.versionId()).isNotBlank().isNotEqualTo(member.version());
        assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.managedBucket())
                .key(member.key())).asByteArray()).containsExactly(replacement);
        requireExactBytes(storage, member.scopeSha256(), original, source);

        String execution = UUID.randomUUID().toString();
        var insert = new FrozenStageCoordinatorFixtureMain.RetainedInsert(execution, source.version(),
                source.fingerprint(), reference.uri(), reference.mimeType(), reference.object().size(),
                reference.object().checksum());
        var pending = Files.createTempFile(root, "private-insert-", ".pending",
                java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
                        java.nio.file.attribute.PosixFilePermissions.fromString("rw-------")));
        JsonMapperFactory.shared().writeValue(pending.toFile(), insert);
        Files.move(pending, root.resolve(FrozenStageCoordinatorFixtureMain.RETAINED_INSERT),
                StandardCopyOption.ATOMIC_MOVE);
        Awaitility.await("original held FILE write and exact pin retirement").atMost(TIMEOUT).until(() ->
                processes.coordinatorReceiptReady(root.resolve(FrozenStageCoordinatorFixtureMain.RETAINED_SUBMITTED))
                        && PublishedLanceSchemaOracle.retainedFileCommitted(db, execution, source.fingerprint()));
        PublishedLanceSchemaOracle.verifyFileCopy(db, CATALOG, storage,
                root.resolve("copied-file-snapshot"), source, execution, original, 2);
        var second = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 2);
        requireTypedReplayCopy(db, storage, first, second, 2);
        String statementSql = "INSERT INTO " + table + " SELECT CAST(303 AS BIGINT), BLOB_SLICE('"
                + CATALOG + ".default." + TABLE + "', '" + COLUMN + "', " + source.version()
                + ", '" + reference.publicationId() + "')";
        var command = processes.command(statementSql, flight);
        Awaitility.await("SQL copy of the original FILE and retirement of both reads").atMost(TIMEOUT)
                .until(() -> PublishedLanceSchemaOracle.retainedFileCommitted(
                        db, command.queryId(), source.fingerprint()));
        PublishedLanceSchemaOracle.verifyFileCopy(db, CATALOG, storage,
                root.resolve("sql-copied-file-snapshot"), source, command.queryId(), original, 3);
        var third = IndependentLancePartitionDatasetE2ETest.extentFixtureSnapshot(db, CATALOG, 3);
        requireTypedReplayCopy(db, storage, second, third, 3);
        rejectUnauthorizedCopies(processes, statementSql, reference.publicationId(), source.fingerprint());
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(101);
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(202);
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(303);
            assertThat(rows.next()).isFalse();
        }
    }

    private static void requireTypedReplayCopy(javax.sql.DataSource db, IndependentStageStorage storage,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot prior,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot current, long rows) throws Exception {
        IndependentLancePartitionDatasetE2ETest.requireExtentFixtureRowCount(
                db, current.membershipId(), prior.membershipId(), rows, true);
        IndependentLancePartitionDatasetE2ETest.requireExactExtentFixtureObjects(
                db, current.membershipId(), storage.objects(), storage.managedBucket(), true);
        IndependentLancePartitionDatasetE2ETest.requireExtentIndependentObservation(db, current.membershipId());
        assertThat(IndependentLancePartitionDatasetE2ETest.extentFixtureRoot(db, current.membershipId())
                .getParentPackSha256()).isEqualTo(IndependentLancePartitionDatasetE2ETest
                        .extentFixtureRoot(db, prior.membershipId()).getPackSha256());
    }

    private static void rejectUnauthorizedCopies(IndependentLocalProcesses processes, String sql,
            UUID publication, String fingerprint) throws Exception {
        var db = processes.metadataDataSource();
        var tables = new JdbcTableControlStore(db);
        var table = tables.find(CATALOG, "default", TABLE).orElseThrow().tableId();
        var filters = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(db);
        var masks = new org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore(db);
        long held = filePins(db, fingerprint);
        try (var connection = processes.openInsertOnlyJdbc(); var writer = connection.createStatement()) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.execute(sql))
                    .isInstanceOf(java.sql.SQLException.class)
                    .hasMessageContaining(org.pangrova.common.enums.PangrovaErrorCode.ACCESS_DENIED.getCode())
                    .hasMessageContaining("SELECT").hasMessageContaining(CATALOG + ".default." + TABLE);
        }
        assertThat(filePins(db, fingerprint)).isEqualTo(held);
        try (var other = processes.openSecondTenantJdbc(); var peer = other.createStatement()) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> peer.execute(sql))
                    .isInstanceOf(java.sql.SQLException.class);
        }
        try (var connection = processes.openJdbc(); var client = connection.createStatement()) {
            for (var invalid : List.of(sql.replace(publication.toString(), UUID.randomUUID().toString()),
                    sql.replace("'" + COLUMN + "'", "'unknown_field'"))) {
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> client.execute(invalid))
                        .isInstanceOf(java.sql.SQLException.class);
            }
            filters.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, "hide_files", CATALOG,
                    "default", TABLE, "FALSE", List.of(), true, 1, table));
            var policy = filters.getPolicies(table).stream().filter(item -> item.policyName().equals("hide_files"))
                    .findFirst().orElseThrow();
            try {
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> client.execute(sql))
                        .isInstanceOf(java.sql.SQLException.class);
            } finally {
                filters.deletePolicy(policy.policyId());
            }
            masks.saveColumnMask(new org.pangrova.security.api.mask.ColumnMask(0, "mask_files", CATALOG,
                    "default", TABLE, COLUMN, "NULL", List.of(), List.of(), true, table));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> client.execute(sql))
                    .isInstanceOf(java.sql.SQLException.class);
        }
        assertThat(filePins(db, fingerprint)).isEqualTo(held);
    }

    private static long filePins(javax.sql.DataSource db, String fingerprint) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace LIKE 'stage-file-read:%' AND fingerprint=?
                """)) {
            query.setString(1, fingerprint);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private static void requireExactBytes(IndependentStageStorage storage, String scope, byte[] input,
            FrozenStagePublicationAssertions.Published first) {
        assertThat(first.sources()).singleElement().satisfies(source -> {
            assertThat(source.provider()).isEqualToIgnoringCase("s3");
            assertThat(source.scopeSha256()).isEqualTo(scope);
            assertThat(source.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(input));
            assertThat(storage.objects().getObjectAsBytes(builder -> builder.bucket(storage.managedBucket())
                    .key(source.key()).versionId(source.version())).asByteArray()).containsExactly(input);
        });
    }

    private record OutputObjects(Set<OutputRevision> versions, Set<OutputRevision> deleteMarkers) {}

    private record OutputRevision(String key, String version) {}

    private static OutputObjects observeOutputObjects(IndependentStageStorage storage) {
        // The bucket is fresh and owned by this fixture; fail rather than accept a partial inventory.
        var page = storage.objects().listObjectVersions(builder -> builder.bucket(storage.managedBucket()).maxKeys(128));
        assertThat(page.isTruncated()).as("complete inventory for the isolated Stage output bucket").isFalse();
        var versions = new HashSet<OutputRevision>();
        for (var version : page.versions()) {
            assertThat(version.versionId()).isNotBlank();
            assertThat(versions.add(new OutputRevision(version.key(), version.versionId()))).isTrue();
        }
        assertThat(versions).isNotEmpty();
        var deleteMarkers = new HashSet<OutputRevision>();
        for (var marker : page.deleteMarkers()) {
            assertThat(marker.versionId()).isNotBlank();
            assertThat(deleteMarkers.add(new OutputRevision(marker.key(), marker.versionId()))).isTrue();
        }
        return new OutputObjects(Set.copyOf(versions), Set.copyOf(deleteMarkers));
    }

    private static void awaitSubmission(IndependentLocalProcesses processes, Path root) {
        var receipt = root.resolve("submitted-" + processes.coordinatorPid());
        Awaitility.await("original authenticated Stage submission").atMost(TIMEOUT)
                .until(() -> processes.coordinatorReceiptReady(receipt));
    }

    private record Destination(UUID stageId, UUID tableId, StageImportJobStore.Destination target) {}

    private static Destination createSources(IndependentStageStorage storage, IndependentLocalProcesses processes)
            throws Exception {
        var db = processes.metadataDataSource();
        processes.createSourceCatalog();
        var sql = ResultProtocol.GRPC_TLS;
        processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", sql);
        assertThat(new JdbcStorageProfileRegistry(db).createIfAbsent(storage.sourceProfile())).isTrue();
        for (Privilege privilege : Set.of(Privilege.READ_STORAGE_PROFILE, Privilege.VIEW_STORAGE_PROFILE)) {
            new JdbcGrantStore(db).addGrant(PrivilegeGrant.of("spec_process_operator", privilege, "STORAGE_PROFILE",
                    IndependentStageStorage.PROFILE, null, null, null));
        }
        processes.command("CREATE EXTERNAL STAGE spec_catalog.default.landing URL = '"
                + storage.stageLocation() + "' STORAGE_PROFILE = '" + IndependentStageStorage.PROFILE + "'", sql);
        var stage = new JdbcFileSpaceRegistry(db).find(FileSpaceType.STAGE, "spec_catalog", "default", "landing")
                .orElseThrow();
        var keys = storage.credentials().resolveCredentials();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector'='lance','warehouse'='s3://"
                + storage.managedBucket() + "/warehouse','native.storage.s3.endpoint'='"
                + storage.sourceProfile().endpoint() + "','native.storage.s3.region'='us-east-1',"
                + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='true',"
                + "'native.storage.s3.access-key'='" + keys.accessKeyId()
                + "','native.storage.s3.secret-key'='" + keys.secretAccessKey() + "')", sql);
        processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", sql);
        processes.command("CREATE TABLE " + CATALOG + ".default." + TABLE + " (" + COLUMN + " FILE MANAGED)", sql);
        var table = new JdbcTableControlStore(db).find(CATALOG, "default", TABLE).orElseThrow();
        return new Destination(stage.id(), table.tableId(), new StageImportJobStore.Destination(
                table.tableId().toString(), new StageImportRows.Target(CATALOG, "default", TABLE, COLUMN),
                table.formatTableUuid(), table.catalogIncarnationId(), table.catalogRevision(), 0));
    }

    private static Path fixtureObservation(Path root, String role, String scope,
            org.pangrova.protocol.rest.worker.WorkerRegistrationRequest worker) throws Exception {
        // This records what the fixture is configured to exercise, not a fabricated successful production report.
        var file = root.resolve(role + "-candidate.json");
        JsonMapperFactory.shared().writeValue(file.toFile(), Map.of("purpose", "isolated-test-candidate", "role", role,
                "scope", scope, "worker", worker.workerId(), "observedInventory", worker.capabilityInventory()));
        return file;
    }
}
