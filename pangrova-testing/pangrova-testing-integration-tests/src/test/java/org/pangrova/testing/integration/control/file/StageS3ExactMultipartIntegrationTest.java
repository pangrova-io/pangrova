package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.coordinator.file.importing.StageDisplacedObjectRetirement;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual installed S3 SDK + database original Stage reservation/part recovery, not public or Native qualification. */
@Isolated
class StageS3ExactMultipartIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final long FIRST = 8L * 1024 * 1024;
    private static final long TAIL = 137;
    private static final long SIZE = FIRST + TAIL;
    private static final long READ_WINDOW = 1024 * 1024;
    private static final String OWNER = "123456789012";
    private static final String KMS = "arn:aws:kms:us-east-1:123456789012:key/fixture-key";

    @TempDir Path directory;

    @Test
    void originalS3DisplacedStageVersionRetiresWithoutDeletingWinnerOrReplacement() throws Exception {
        exerciseDisplacedStageVersion(MigratedPostgres.create(), directory);
    }

    static void exerciseDisplacedStageVersion(DataSource db, Path directory) throws Exception {
        exerciseDisplacedStageVersion(db, directory, 0);
    }

    @Test
    void exactForeignMediaCustodyAndOriginalStageHandoffSerialize() throws Exception {
        for (int mode = 1; mode <= 4; mode++) {
            exerciseDisplacedStageVersion(MigratedPostgres.create(),
                    Files.createDirectory(directory.resolve("custody-" + mode)), mode);
        }
    }

    @Test
    void originalStageWitnessSurvivesRetirementHandoffMigrationWithoutInventedMarker() throws Exception {
        var db = org.pangrova.testing.testkit.postgres.SharedPostgres.isolatedDataSource();
        org.flywaydb.core.Flyway.configure().dataSource(db).locations("classpath:db/migration").target("407")
                .load().migrate();
        exerciseDisplacedStageVersion(db, directory, 5);
    }

    static void exerciseDisplacedStageVersion(DataSource db, Path directory, int mode) throws Exception {
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm(); var provider = provider()) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            byte[] bytes = {19, 21, 36};
            Path draft = Files.write(directory.resolve("retirement-draft.bin"), bytes);
            var incomingAccessor = provider.accessor(incoming.profile());
            var managed = provider.accessor(destination.profile());
            var revision = incomingAccessor.putReservedRevision(incoming, "original.bin",
                    new ByteArrayInputStream(bytes), bytes.length, null);
            var original = new StageImportManifest.Source("original.bin", revision.versionId(),
                    incomingAccessor.statReservedRevision(incoming, revision).etag(), bytes.length);
            var content = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), Sha256Digests.sha256Hex(bytes),
                    bytes.length);
            UUID winner = null;
            StageOriginalLateReceiptIntegrationTest.Attempt latest = null;
            for (int n = 0; n < 2; n++) {
                var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                        incoming.profile().name(), original, content, 120_000);
                var attempt = issued.attempt();
                latest = attempt;
                var selected = StageExactPublication.publish(attempt.store().exactPublication(attempt.request(),
                        USER, attempt.owner()), managed, destination, attempt.receipt(), draft,
                        new Budget(Long.MAX_VALUE));
                var source = PreparedFileSource.newBuilder().setSourceVersionId(original.immutableVersion())
                        .setTenantScope(content.tenantScope()).setContentSha256(content.checksum())
                        .setContentSize(content.size()).setMimeType(attempt.receipt().mimeType())
                        .setExactManagedPublication(ExactManagedPublicationCodec.encode(
                                selected.publicationId(), selected.revision()));
                // Synthetic terminal bytes isolate S3 provider behavior; actual journal, store and join are used.
                var result = SourcePreparationResult.newBuilder().setAttempt(issued.seal().getAttempt())
                        .setRequestSha256(issued.seal().getCanonicalRequestChecksum()).setIoJoined(true)
                        .setSource(source).build();
                attempt.store().join(attempt.request(), result.toByteArray(), true, USER, attempt.owner());
                if (winner == null) winner = selected.publicationId();
                else assertThat(selected.publicationId()).isEqualTo(winner);
            }
            var owner = java.util.Objects.requireNonNull(latest);
            var manifest = owner.manifest();
            owner.jobs().cancel(manifest.importId(), manifest.tenantId(), USER);
            assertThat(owner.store().abort(manifest.importId(), manifest.sha256(), USER, owner.owner()).aborted())
                    .isTrue();
            assertThat(owner.jobs().finish(manifest.importId(), StageImportTerminal.ABORTED, owner.owner()).terminal())
                    .contains(StageImportTerminal.ABORTED);
            var anchors = new JdbcExecutionAnchorStore(db);
            assertThat(anchors.release(owner.owner())).isTrue();
            var retirement = new StageDisplacedObjectRetirement(owner.store(),
                    installed -> assertThat(installed.revisionScopeSha256())
                            .isEqualTo(destination.revisionScopeSha256()));
            if (mode == 5) {
                verifyHistoricalWitnessUpgrade(db, fixture, destination, managed, owner, winner, anchors, retirement);
                return;
            }
            if (mode != 0) {
                verifyCustodyRace(db, fixture, destination, managed, owner, winner, anchors, retirement, mode);
                return;
            }
            try (var connection = db.getConnection()) {
                StageDisplacedEvidenceAssertions.verifyProviderRetirement(connection, managed, destination, winner,
                        candidate -> {
                            var renewed = anchors.tryAcquire(manifest.executionId(), "maintenance", "fixture",
                                    Duration.ofSeconds(30)).orElseThrow();
                            assertThat(renewed.fencingToken()).isGreaterThan(owner.owner().fencingToken());
                            try {
                                assertThatThrownBy(() -> retirement.reclaim(manifest, candidate, USER,
                                        owner.owner(), destination, managed))
                                        .isInstanceOf(ExecutionOwnerLostException.class);
                                return retirement.reclaim(manifest, candidate, USER, renewed, destination, managed)
                                        .orElseThrow();
                            } finally {
                                assertThat(anchors.release(renewed)).isTrue();
                            }
                        });
            }
            assertThat(fixture.calls().stream().filter(value -> value.startsWith("delete-version:")).count()).isOne();
            assertThat(fixture.observedSignedOwner()).isTrue();
        }
    }

    private static void verifyCustodyRace(DataSource db, S3VersionedMultipartFixture fixture,
            ObjectLocation destination, ObjectStoreAccessor managed,
            StageOriginalLateReceiptIntegrationTest.Attempt original, UUID winner, JdbcExecutionAnchorStore anchors,
            StageDisplacedObjectRetirement retirement, int mode) throws Exception {
        var manifest = original.manifest();
        var owner = anchors.tryAcquire(manifest.executionId(), "maintenance", "fixture",
                Duration.ofSeconds(60)).orElseThrow();
        var pool = Executors.newFixedThreadPool(2);
        UUID candidate = displacedCandidate(db, winner);
        try {
            var proof = original.store().inspectDisplacedVersion(manifest.importId(), manifest.sha256(),
                    candidate, USER, owner).orElseThrow();
            assertThat(original.store().inspectDisplacedVersion(manifest.importId(), manifest.sha256(),
                    winner, USER, owner)).isEmpty();
            assertThatThrownBy(() -> retirement.reclaim(manifest, candidate, USER, original.owner(),
                    destination, managed)).isInstanceOf(ExecutionOwnerLostException.class);
            boolean pinFirst = mode <= 2;
            boolean commitFirst = mode == 1 || mode == 3;
            if (pinFirst) {
                try (var pin = db.getConnection()) {
                    pin.setAutoCommit(false);
                    addDatasetMediaOwner(pin, "foreign-displaced-stage", proof.revision(), destination.profile().bucket(), true);
                    var handoff = pool.submit(() -> retirement.reclaim(manifest, candidate, USER, owner, destination, managed));
                    awaitBlockedBy(db, backendPid(pin));
                    if (commitFirst) {
                        pin.commit();
                        assertThatThrownBy(() -> handoff.get(15, TimeUnit.SECONDS))
                                .hasStackTraceContaining("Stage displaced object version is held by another owner");
                    } else {
                        pin.rollback();
                        assertThat(handoff.get(15, TimeUnit.SECONDS).orElseThrow().observation())
                                .isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                    }
                }
            } else {
                try (var gate = db.getConnection(); var sql = gate.createStatement()) {
                    sql.execute("""
                            CREATE FUNCTION test_pause_stage_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
                            BEGIN PERFORM pg_advisory_xact_lock(718204806);
                            """ + (commitFirst ? " RETURN NEW; " : " RAISE EXCEPTION 'fixture rollback handoff'; ") + """
                            END $$;
                            CREATE TRIGGER test_pause_stage_handoff BEFORE UPDATE ON stage_import_exact_joined_selections
                                FOR EACH ROW WHEN (OLD.displaced_reclaim_reserved_at IS NULL
                                    AND NEW.displaced_reclaim_reserved_at IS NOT NULL)
                                EXECUTE FUNCTION test_pause_stage_handoff();
                            """);
                    sql.execute("SELECT pg_advisory_lock(718204806)");
                    var handoff = pool.submit(() -> retirement.reclaim(manifest, candidate, USER, owner, destination, managed));
                    int reclaimer = awaitBlockedBy(db, backendPid(gate));
                    var pin = pool.submit(() -> {
                        try (var c = db.getConnection()) {
                            c.setAutoCommit(false);
                            if (commitFirst) {
                                assertThatThrownBy(() -> addDatasetMediaOwner(c, "foreign-late-stage", proof.revision(),
                                        destination.profile().bucket(), true)).hasMessageContaining("held by exact cleanup");
                                c.rollback();
                            } else {
                                addDatasetMediaOwner(c, "foreign-late-stage", proof.revision(), destination.profile().bucket(), true);
                                c.commit();
                            }
                        }
                        return true;
                    });
                    awaitBlockedBy(db, reclaimer);
                    sql.execute("SELECT pg_advisory_unlock(718204806)");
                    if (commitFirst) {
                        assertThat(handoff.get(15, TimeUnit.SECONDS).orElseThrow().observation())
                                .isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                    } else {
                        assertThatThrownBy(() -> handoff.get(15, TimeUnit.SECONDS)).hasStackTraceContaining("fixture rollback handoff");
                    }
                    assertThat(pin.get(15, TimeUnit.SECONDS)).isTrue();
                    sql.execute("DROP TRIGGER test_pause_stage_handoff ON stage_import_exact_joined_selections");
                    sql.execute("DROP FUNCTION test_pause_stage_handoff()");
                }
            }
            boolean retired = pinFirst != commitFirst;
            if (retired) {
                assertThat(retirement.reclaim(manifest, candidate, USER, owner, destination, managed).orElseThrow().observation())
                        .isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
                try (var c = db.getConnection(); var q = c.prepareStatement("""
                        UPDATE stage_import_exact_joined_selections SET displaced_reclaim_reserved_at=NULL,
                            displaced_reclaim_bucket=NULL WHERE candidate_publication_id=?
                        """)) {
                    q.setObject(1, candidate);
                    assertThatThrownBy(q::executeUpdate).hasMessageContaining("handoff is immutable");
                }
            } else {
                assertThat(managed.statRevision(destination, proof.revision()).size()).isEqualTo(proof.revision().sizeBytes());
                assertThatThrownBy(() -> retirement.reclaim(manifest, candidate, USER, owner, destination, managed))
                        .hasMessageContaining("held by another owner");
            }
            verifyRetirementMarker(db, fixture, destination, candidate, retired);
        } finally {
            pool.shutdownNow();
            assertThat(anchors.release(owner)).isTrue();
        }
    }

    private static UUID displacedCandidate(DataSource db, UUID winner) throws java.sql.SQLException {
        UUID candidate;
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT candidate_publication_id FROM stage_import_exact_joined_selections
                WHERE selected_publication_id=? AND candidate_publication_id<>selected_publication_id
                """)) {
            q.setObject(1, winner);
            try (var r = q.executeQuery()) {
                assertThat(r.next()).isTrue();
                candidate = r.getObject(1, UUID.class);
                assertThat(r.next()).isFalse();
            }
        }
        return candidate;
    }

    private static void verifyHistoricalWitnessUpgrade(DataSource db, S3VersionedMultipartFixture fixture,
            ObjectLocation destination, ObjectStoreAccessor managed,
            StageOriginalLateReceiptIntegrationTest.Attempt original, UUID winner, JdbcExecutionAnchorStore anchors,
            StageDisplacedObjectRetirement retirement) throws Exception {
        var manifest = original.manifest();
        var owner = anchors.tryAcquire(manifest.executionId(), "maintenance", "fixture",
                Duration.ofSeconds(60)).orElseThrow();
        UUID candidate = displacedCandidate(db, winner);
        try {
            var before = original.store().inspectDisplacedVersion(manifest.importId(), manifest.sha256(),
                    candidate, USER, owner).orElseThrow();
            assertThat(org.flywaydb.core.Flyway.configure().dataSource(db).locations("classpath:db/migration")
                    .load().migrate().migrationsExecuted).isEqualTo(1);
            org.flywaydb.core.Flyway.configure().dataSource(db).locations("classpath:db/migration").load().validate();
            assertThat(original.store().inspectDisplacedVersion(manifest.importId(), manifest.sha256(),
                    candidate, USER, owner)).contains(before);
            verifyRetirementMarker(db, fixture, destination, candidate, false);
            assertThat(managed.statRevision(destination, before.revision()).size())
                    .isEqualTo(before.revision().sizeBytes());
            assertThat(retirement.reclaim(manifest, candidate, USER, owner, destination, managed)
                    .orElseThrow().observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            verifyRetirementMarker(db, fixture, destination, candidate, true);
        } finally {
            assertThat(anchors.release(owner)).isTrue();
        }
    }

    private static void verifyRetirementMarker(DataSource db, S3VersionedMultipartFixture fixture,
            ObjectLocation destination, UUID candidate, boolean retired) throws java.sql.SQLException {
        assertThat(fixture.calls().stream().filter(value -> value.startsWith("delete-version:")).count())
                .isEqualTo(retired ? 1 : 0);
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT displaced_reclaim_reserved_at IS NOT NULL, displaced_reclaim_bucket
                FROM stage_import_exact_joined_selections WHERE candidate_publication_id=?
                """)) {
            q.setObject(1, candidate);
            try (var r = q.executeQuery()) {
                assertThat(r.next()).isTrue();
                assertThat(r.getBoolean(1)).isEqualTo(retired);
                assertThat(r.getString(2)).isEqualTo(retired ? destination.profile().bucket() : null);
            }
        }
    }

    private static int backendPid(java.sql.Connection c) throws java.sql.SQLException {
        try (var q = c.createStatement(); var r = q.executeQuery("SELECT pg_backend_pid()")) {
            assertThat(r.next()).isTrue();
            return r.getInt(1);
        }
    }

    private static int awaitBlockedBy(DataSource db, int blocker) {
        var blocked = new AtomicInteger();
        org.awaitility.Awaitility.await("real PostgreSQL custody lock waiter").atMost(Duration.ofSeconds(10)).until(() -> {
            try (var c = db.getConnection(); var q = c.prepareStatement("""
                    SELECT pid FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid)) LIMIT 1
                    """)) {
                q.setInt(1, blocker);
                try (var r = q.executeQuery()) {
                    if (!r.next()) return false;
                    blocked.set(r.getInt(1));
                    return true;
                }
            }
        });
        return blocked.get();
    }

    @Test
    void actualS3OriginalPartCustodySurvivesCanonicalPredecessorDrainAndCompletesOnlyUntouchedTail() throws Exception {
        var db = MigratedPostgres.create();
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm()) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            var draft = originalSource(incoming);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), draft.source(), draft.object(), 120_000);
            var first = issued.attempt();
            var firstBudget = new Budget(FIRST);
            try (var provider = provider()) {
                assertThatThrownBy(() -> publish(first, provider.accessor(destination.profile()), destination, draft, firstBudget))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture transfer stopped");
            }
            assertThat(firstBudget.written).isEqualTo(FIRST);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();

            byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
            first.store().closePredecessor(first.manifest().importId(), first.manifest().sha256(),
                    first.request().attempt(), drain, USER, first.owner());
            var successor = StageOriginalLateReceiptIntegrationTest.issueExistingSource(db, first.store(),
                    first.jobs(), first.manifest(), first.owner(), draft.source(), draft.object(), 120_000).attempt();
            var resumed = new Budget(Long.MAX_VALUE);
            StageExactPublication.Selection selected;
            try (var provider = provider()) {
                selected = publish(successor, provider.accessor(destination.profile()), destination, draft, resumed);
            }
            assertThat(resumed.written).isEqualTo(TAIL);
            assertThat(resumed.read).isEqualTo(SIZE);
            assertThat(selected.object()).isEqualTo(draft.object());
            assertThat(selected.revision().versionId()).isNotEqualTo(draft.source().immutableVersion());
            assertThat(selected.revision().scopeSha256()).isEqualTo(destination.revisionScopeSha256());
            assertThat(fixture.completedObjects()).isEqualTo(2);
            assertThat(fixture.calls().stream().filter("initiate"::equals).count()).isOne();
            assertThat(fixture.calls().stream().filter(call -> call.startsWith("part-")).toList())
                    .containsExactly("part-1", "part-2");
            assertThat(fixture.calls().stream().filter("complete"::equals).count()).isOne();
            assertThat(fixture.negotiated()).containsExactly("CRC32/FULL_OBJECT", "CRC32", "CRC32", "FULL_OBJECT");
            assertThat(fixture.observedSignedOwner()).isTrue();
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            // No Worker joined result or child publication is inferred by proving the V201 selected receipt.
            assertThat(count(db, "stage_import_exact_joined_selections")).isZero();
            assertThat(count(db, "stage_import_write_bindings")).isZero();
        }
    }

    @Test
    void changedDraftBytesCannotFreezeOrIssueCompletion() throws Exception {
        var db = MigratedPostgres.create();
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm()) {
            var incoming = location(fixture, "source-profile", "incoming");
            var destination = location(fixture, "managed", "managed");
            var draft = originalSource(incoming);
            var issued = StageOriginalLateReceiptIntegrationTest.openIssuedOriginal(db, destination,
                    incoming.profile().name(), draft.source(), draft.object(), 120_000);
            try (var output = Files.newOutputStream(draft.path(), java.nio.file.StandardOpenOption.WRITE)) {
                output.write(0xff);
            }
            try (var provider = provider()) {
                var accessor = provider.accessor(destination.profile());
                assertThatThrownBy(() -> publish(issued.attempt(), accessor, destination, draft, new Budget(SIZE)))
                        .isInstanceOf(java.io.IOException.class).hasMessageContaining("differs from original content");
            }
            assertThat(fixture.calls()).doesNotContain("complete");
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
        }
    }

    @Test
    void actualS3PositiveHeadWithoutImmutableMetadataRetainsOnlyDiscoveryRejection() throws Exception {
        var db = MigratedPostgres.create();
        var jobs = new JdbcStageImportJobStore(db, new JdbcExecutionTransactionFence());
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var fixture = new S3VersionedMultipartFixture(directory, "bucket", OWNER);
                var ignored = fixture.trustInIsolatedJvm()) {
            var incoming = location(fixture, "source-profile", "incoming");
            try (var provider = provider()) {
                var accessor = provider.accessor(incoming.profile());
                byte[] bytes = {1, 2, 3};
                var original = accessor.putReservedRevision(incoming, "a.png", new ByteArrayInputStream(bytes),
                        bytes.length, null);
                var exact = accessor.head(incoming, "a.png");
                assertThat(exact.immutableVersionId()).isEqualTo(original.versionId());
                fixture.omitCurrentHeadVersion(true);
                var current = StageSourceSelection.discoverCurrent(List.of("a.png", "b.png"));
                var expected = StageSourceSelection.expectedExact(List.of(
                        new StageSourceSelection.Source("a.png", original.versionId(), exact.size()),
                        new StageSourceSelection.Source("b.png", "requested-version", 1L)));
                for (var selection : List.of(current, expected)) {
                    var submission = discoverySubmission(selection);
                    var id = submission.importId();
                    jobs.submit(submission, USER);
                    var owner = anchors.tryAcquire(submission.executionId(), "owner", "fixture",
                            Duration.ofMinutes(2)).orElseThrow();
                    var stat = accessor.head(incoming, "a.png");
                    assertThat(stat.path()).isEqualTo("a.png");
                    assertThat(stat.size()).isEqualTo(bytes.length);
                    assertThat(stat.immutableVersionId()).isNull();
                    assertThat(stat.providerVersion()).isEqualTo(stat.etag());
                    var rejected = jobs.rejectDiscovery(id, stat, owner);
                    assertThat(rejected.terminal()).contains(StageImportTerminal.ABORTED);
                    assertThat(rejected.failureCode()).isEqualTo("STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE");
                    assertThat(rejected.discovered()).isEmpty();
                    assertThat(rejected.manifest()).isEmpty();
                    assertThat(jobs.rejectDiscovery(id, stat, owner)).isEqualTo(rejected);
                    assertThat(anchors.yield(owner)).isTrue();
                    var page = jobs.sources(id, "tenant", USER.principal(), 0, 2).orElseThrow();
                    assertThat(page.sources().get(0).discoveryFailureCode())
                            .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE);
                    assertThat(page.sources().get(0).sourceSha256()).isNull();
                    assertThat(page.sources().get(0).sizeBytes()).isNull();
                    assertThat(page.sources().get(1).discoveryFailureCode()).isNull();
                    assertThat(jobs.submit(submission, USER)).isEqualTo(rejected);
                    assertThat(jobs.runnable(StagePublicationMode.GOVERNED_CONTENT, 10)).doesNotContain(id);
                }
                assertThatThrownBy(() -> accessor.head(incoming, "unavailable.png"))
                        .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
                // Historical exact metadata remains independent of the current HEAD response shape.
                assertThat(accessor.statRevision(incoming, original).immutableVersionId())
                        .isEqualTo(original.versionId());
                fixture.omitCurrentHeadVersion(false);
                assertThat(accessor.head(incoming, "a.png").immutableVersionId()).isEqualTo(original.versionId());
            }
            assertThat(fixture.observedSignedOwner()).isTrue();
        }
        assertThat(count(db, "stage_import_discovery_rejections")).isEqualTo(2);
        assertThat(count(db, "stage_import_job_discovery")).isZero();
        assertThat(count(db, "stage_import_manifests")).isZero();
        assertThat(count(db, "stage_import_copy_admissions")).isZero();
        assertThat(count(db, "stage_import_write_bindings")).isZero();
        assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
    }

    private static StageImportJobStore.Submission discoverySubmission(StageSourceSelection selection) {
        var target = new StageImportJobStore.Destination("table-id",
                new StageImportRows.Target("lake", "data", "events", "file"), "physical",
                "catalog-incarnation", 1, 0);
        return new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", USER.principal(),
                UUID.randomUUID(), Instant.EPOCH, "source-profile", UUID.randomUUID(), 1, target,
                "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, selection);
    }

    private static StageExactPublication.Selection publish(StageOriginalLateReceiptIntegrationTest.Attempt attempt,
            ObjectStoreAccessor accessor, ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        return StageExactMultipartPublication.publish(attempt.store().exactMultipartPublication(attempt.request(),
                USER, attempt.owner()), accessor, destination, attempt.receipt(), draft.path(), budget);
    }

    private Draft originalSource(ObjectLocation source) throws IOException {
        Path bytes = Files.createTempFile(directory, "original-source-", ".data");
        byte[] buffer = new byte[64 * 1024];
        var digest = Sha256Digests.sha256();
        try (var output = Files.newOutputStream(bytes)) {
            Arrays.fill(buffer, (byte) 19);
            for (long offset = 0; offset < FIRST; offset += buffer.length) {
                output.write(buffer);
                digest.update(buffer);
            }
            Arrays.fill(buffer, 0, (int) TAIL, (byte) 29);
            output.write(buffer, 0, (int) TAIL);
            digest.update(buffer, 0, (int) TAIL);
        }
        String sha256 = HexFormat.of().formatHex(digest.digest());
        Path draft = Files.createTempFile(directory, "exact-stage-draft-", ".data");
        try (var provider = provider(); var input = Files.newInputStream(bytes)) {
            var accessor = provider.accessor(source.profile());
            String key = "original.bin";
            var original = accessor.putReservedRevision(source, key, input, SIZE, null);
            var stat = accessor.statReservedRevision(source, original);
            try (var output = Files.newOutputStream(draft)) {
                for (long offset = 0; offset < SIZE;) {
                    long length = Math.min(READ_WINDOW, SIZE - offset);
                    try (var range = accessor.openRevisionRange(source, original, offset, length)) {
                        assertThat(range.transferTo(output)).isEqualTo(length);
                    }
                    offset += length;
                }
            }
            var verified = Sha256Digests.sha256();
            try (var reopened = Files.newInputStream(draft)) {
                for (int n; (n = reopened.read(buffer)) != -1;) verified.update(buffer, 0, n);
            }
            assertThat(HexFormat.of().formatHex(verified.digest())).isEqualTo(sha256);
            var entry = new StageImportManifest.Source(key, original.versionId(), stat.etag(), SIZE);
            return new Draft(draft, entry, new BlobObjectId(Sha256Digests.sha256Hex("tenant"), sha256, SIZE));
        }
    }

    private static ObjectLocation location(S3VersionedMultipartFixture fixture, String name, String root) {
        return new ObjectLocation(new StorageProfile(name, StorageType.S3, "bucket", root,
                fixture.endpoint(), "us-east-1", Map.of(), Map.of("path-style-access", "true",
                        StorageProfile.EXPECTED_BUCKET_OWNER, OWNER, "sse-type", "aws:kms", "sse-kms-key-id", KMS)),
                root);
    }

    private static S3ObjectStoreAccessorProvider provider() {
        return new S3ObjectStoreAccessorProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture")));
    }

    private static long count(DataSource db, String relation) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT count(*) FROM " + relation)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private record Draft(Path path, StageImportManifest.Source source, BlobObjectId object) {}

    private static final class Budget implements StageExactPublication.Admission {
        private final long maxWrite;
        private long written;
        private long read;

        Budget(long maxWrite) { this.maxWrite = maxWrite; }
        @Override public void checkpoint() {}
        @Override public void reserveWrite(long bytes) {
            if (bytes > maxWrite - written) throw new IllegalStateException("fixture transfer stopped");
            written += bytes;
        }
        @Override public void reserveRead(long bytes) { read += bytes; }
    }

    private static void addDatasetMediaOwner(java.sql.Connection connection, String dataset,
            ExactObjectRevision revision, String bucket, boolean checkCustody) throws java.sql.SQLException {
        var incarnation = java.util.UUID.randomUUID();
        if (bucket != null) {
            try (var profile = connection.prepareStatement("""
                    INSERT INTO storage_profile_definitions
                        (name,incarnation_id,revision,storage_type,bucket,object_prefix,endpoint,region,options)
                    VALUES(?, ?,1,'S3',?,'','https://stage.example','us-east-1','{}')
                    """)) {
                profile.setString(1, dataset);
                profile.setObject(2, incarnation);
                profile.setString(3, bucket);
                profile.executeUpdate();
            }
        }
        if (checkCustody) {
            var identity = new JdbcObjectVersionCustodyFence.ObjectVersion(
                    revision.provider().name(), revision.objectKey(), revision.versionId());
            JdbcObjectVersionCustodyFence.requireAvailable(connection,
                    List.of(new JdbcObjectVersionCustodyFence.VersionPin(incarnation, 1, identity)));
        }
        try (var version = connection.prepareStatement("""
                INSERT INTO training_dataset_versions
                    (tenant_id,catalog_name,schema_name,dataset_name,version,owner_principal,definition_json,
                     definition_sha256,normalized_plan,normalized_plan_sha256,split_kind,split_seed,created_at)
                VALUES('media-tenant','lake','ml',?,1,'owner',
                       '{"external_media":{"members":[{}]},"source_snapshots":{"lake.raw.labels":"1"}}',repeat('d',64),
                       decode('01','hex'),repeat('e',64),'ALL',0,clock_timestamp())
                """);
                var owner = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle
                    (tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,source_format,
                     source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,read_strategy,
                     columns_json,output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES('media-tenant','lake','ml',?,1,'lake.raw.labels','1','ICEBERG','source',
                    's3://dataset-table/labels','schema',repeat('c',64),'SNAPSHOT','["label"]',decode('01','hex'),
                    repeat('a',64),clock_timestamp()-interval '1 day',?,clock_timestamp())
                """)) {
            version.setString(1, dataset);
            version.executeUpdate();
            owner.setString(1, dataset);
            owner.setString(2, dataset);
            owner.executeUpdate();
        }
        enrollDatasetMember(connection, dataset);
        // Use the real commitment constraints and guards, not a physical provider mutation.
        try (var proof = connection.prepareStatement("""
                WITH receipt AS (
                    SELECT jsonb_build_array(jsonb_build_object('profileIncarnation',CAST(? AS text),
                        'profileRevision',1,'object',jsonb_build_object('provider','S3','scopeSha256',repeat('f',64),
                            'objectKey',CAST(? AS text),'versionId',CAST(? AS text)))) AS members
                ), page AS (
                    SELECT members,encode(sha256(convert_to(members::text,'UTF8')),'hex') AS digest FROM receipt
                ), root AS (
                    INSERT INTO training_dataset_external_media_roots
                        (tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,
                         proof_metadata,recorded_at,page_sha256s)
                    SELECT 'media-tenant','lake','ml',?,1,repeat('d',64),repeat('f',64),'{"memberCount":1}',
                        clock_timestamp(),ARRAY[digest] FROM page RETURNING *
                )
                INSERT INTO training_dataset_external_media_pages
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,members,page_sha256)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,members,digest FROM root,page
                """)) {
            proof.setString(1, incarnation.toString());
            proof.setString(2, revision.objectKey());
            proof.setString(3, revision.versionId());
            proof.setString(4, dataset);
            proof.executeUpdate();
        }
    }

    private static void enrollDatasetMember(java.sql.Connection connection, String dataset) throws java.sql.SQLException {
        try (var member = connection.prepareStatement("""
                INSERT INTO dataset_source_retention_members
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,source_id,source_snapshot,
                     source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                     source_identity,pin_owner,pin_state)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    'source-identity',pin_owner,'ABSENT'
                FROM training_dataset_lifecycle WHERE dataset_name=?
                """);
                var intentMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='INTENDED' WHERE dataset_name=?");
                var intentOwner = connection.prepareStatement("""
                        UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED',
                            publication_principal='owner',authorization_scope_bytes=decode('01','hex')
                        WHERE dataset_name=?
                        """);
                var pinMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='PINNED' WHERE dataset_name=?");
                var pinOwner = connection.prepareStatement("UPDATE training_dataset_lifecycle "
                        + "SET pin_state='PINNED' WHERE dataset_name=?")) {
            for (var action : java.util.List.of(member, intentMember, intentOwner, pinMember, pinOwner)) {
                action.setString(1, dataset);
                assertThat(action.executeUpdate()).isOne();
            }
        }
    }

}
