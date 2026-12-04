package org.pangrova.metadata.file;

import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
import org.pangrova.persistence.file.api.enums.StoredStageSourcePhase;
import org.pangrova.common.enums.StagePublicationMode;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Existing Stage prepared/nonce/journal custodians with real PG and official OSS versioned positive I/O. */
class StageExactPublicationAuthorityTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID PROFILE = UUID.randomUUID();
    private static final byte[] DRAIN = {1, 2};

    @TempDir
    Path directory;

    @Test
    void actualStageOwnerAndOriginalSdkWritesSelectOneVerifiedHistoricalVersion() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory);
                var sourceOwner = http.provider(); var firstOwner = http.provider(); var secondOwner = http.provider()) {
            var destination = http.location("managed");
            var incoming = http.location("incoming");
            byte[] bytes = new byte[1024 * 1024 + 3];
            Arrays.fill(bytes, (byte) 7);
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, bytes);
            var first = open(db, destination, draft);
            var second = open(db, destination, draft);
            var firstBudget = new Budget();
            var secondBudget = new Budget();
            var start = new CountDownLatch(1);
            var executor = Executors.newFixedThreadPool(2);
            StageExactPublication.Selection selection;
            try {
                var left = executor.submit(() -> {
                    start.await();
                    return publish(first, firstOwner.accessor(destination.profile()), destination, draft, firstBudget);
                });
                var right = executor.submit(() -> {
                    start.await();
                    return publish(second, secondOwner.accessor(destination.profile()), destination, draft, secondBudget);
                });
                start.countDown();
                selection = left.get(30, TimeUnit.SECONDS);
                assertThat(right.get(30, TimeUnit.SECONDS)).isEqualTo(selection);
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(firstBudget.read).isEqualTo(bytes.length);
            assertThat(secondBudget.read).isEqualTo(bytes.length);
            assertThat(firstBudget.written).isEqualTo(bytes.length);
            assertThat(secondBudget.written).isEqualTo(bytes.length);
            assertThat(http.largestRangeBytes()).isLessThanOrEqualTo(1024 * 1024L);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_verifications")).isEqualTo(2);
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(first.store().read(first.manifest().importId(), first.manifest().sha256(), USER, first.owner())
                    .verified()).isEmpty();
            requireNoLegacyCompletion(first);
            requireNoLegacyCompletion(second);
            // A retained exact selection can read the originally acknowledged version without consulting latest.
            var accessor = firstOwner.accessor(destination.profile());
            String path = destination.requireRevisionPath(StorageType.OSS, selection.revision());
            byte[] replacement = new byte[bytes.length];
            accessor.putReservedRevision(destination, path, new ByteArrayInputStream(replacement),
                    replacement.length, null);
            assertThat(accessor.head(destination, path).immutableVersionId())
                    .isNotEqualTo(selection.revision().versionId());
            try (var input = accessor.openRevisionRange(destination, selection.revision(), 0, 4)) {
                assertThat(input.readAllBytes()).containsExactly(7, 7, 7, 7);
            }
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(2);
            // Private versioned selection is not a public governed FILE verification/join/publication.
            // Observe both jobs after real SDK writes and historical replacement with no additional
            // requests (including HEAD) to the TLS provider.
            int requestsBefore = http.requestCount();
            for (var attempt : List.of(first, second)) {
                var progress = attempt.jobs().sources(attempt.manifest().importId(), "tenant", "alice", 0, 1)
                        .orElseThrow();
                assertThat(progress.job().terminal()).isEmpty();
                assertThat(progress.sources()).containsExactly(new StageImportJobStore.SourceObservation(0,
                        draft.source().relativePath(), StoredStageSourcePhase.PREPARED,
                        draft.source().sha256(), draft.source().sizeBytes(), null, null, null));
            }
            assertThat(http.requestCount()).isEqualTo(requestsBefore);
        }
    }

    @Test
    void unacknowledgedPhysicalWriteAndReadbackMismatchRemainHeldWithoutASecondWriteOnTheSameNonce()
            throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var destination = http.location("managed");
            var accessor = owner.accessor(destination.profile());
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var fixture = open(db, destination, draft);
            var authority = fixture.store().exactPublication(fixture.request(), USER, fixture.owner());
            var candidate = StageExactPublication.ReservationCandidate.prepare(accessor, destination, fixture.receipt());
            // This existing private local fixture has no original cross-process task issuance.
            // The active receiver cannot enroll it or hold new content as a remote publication.
            assertThatThrownBy(() -> fixture.store().activeExactSingle(fixture.request(), USER, fixture.owner())
                    .reserveActive(candidate)).isInstanceOf(AccessDeniedException.class);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            assertThat(count(db, "managed_file_reference_roots")).isZero();
            var reservation = authority.reserve(candidate);
            // Simulate an ordinary process loss after the provider accepted bytes and before retaining its ACK.
            try (var input = Files.newInputStream(draft.path())) {
                accessor.putReservedRevision(destination, reservation.relativePath(), input,
                        fixture.receipt().object().size(), null);
            }
            assertThat(accessor.head(destination, reservation.relativePath()).immutableVersionId()).isNotBlank();
            int writes = http.writes();
            assertThatThrownBy(() -> publish(fixture, accessor, destination, draft, new Budget()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(http.writes()).isEqualTo(writes);
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
            requireNoLegacyCompletion(fixture);

            fixture.store().closePredecessor(fixture.manifest().importId(), fixture.manifest().sha256(),
                    fixture.request().attempt(), DRAIN, USER, fixture.owner());
            var next = new Attempt(fixture.jobs(), fixture.store(), fixture.manifest(), fixture.owner(),
                    request(fixture.store(), fixture.manifest(), fixture.owner()), fixture.receipt());
            var selected = publish(next, accessor, destination, draft, new Budget());
            assertThat(selected.revision().objectKey()).isNotEqualTo(reservation.target().objectKey());
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();

            var damaged = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{4, 5, 6});
            var different = open(db, destination, damaged);
            Files.write(damaged.path(), new byte[]{7, 8, 9});
            assertThatThrownBy(() -> publish(different, accessor, destination, damaged, new Budget()))
                    .isInstanceOf(IOException.class).hasMessageContaining("prepared SHA-256");
            assertThat(count(db, "stage_import_exact_publication_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();

            next.jobs().cancel(next.manifest().importId(), next.manifest().tenantId(), USER);
            next.store().closePredecessor(next.manifest().importId(), next.manifest().sha256(),
                    next.request().attempt(), DRAIN, USER, next.owner());
            assertThat(next.store().abort(next.manifest().importId(), next.manifest().sha256(), USER, next.owner())
                    .aborted()).isTrue();
            assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(2);
        }
    }

    @Test
    void originalKmsWriteAckSurvivesTemporaryExactMetadataUnavailability() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var destination = http.location("managed", Map.of("path-style-access", "true",
                    "sse-type", "KMS", "sse-kms-key-id", "exact-key"));
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var fixture = open(db, destination, draft);
            var accessor = owner.accessor(destination.profile());
            int previousWrites = http.writes();
            http.failNextExactHead();
            assertThatThrownBy(() -> publish(fixture, accessor, destination, draft, new Budget()))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.writes()).isEqualTo(previousWrites + 1);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();

            var retained = acknowledgedRevision(db);
            // Provider verification can recover independently, with no second PUT or logical selection.
            assertThat(accessor.statReservedRevision(destination, retained).immutableVersionId())
                    .isEqualTo(retained.versionId());
            assertThat(http.writes()).isEqualTo(previousWrites + 1);
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
        }
    }

    @Test
    void exactReadOnlyAdapterCannotReserveWritesButSameLiveAttemptCanUseQualifiedOss() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var destination = http.location("managed");
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var fixture = open(db, destination, draft);
            var accessor = owner.accessor(destination.profile());
            accessor.put(destination, "existing", new ByteArrayInputStream(new byte[]{4}), 1, null);
            var readOnly = ReadOnlyObjectStoreAccessor.of(accessor);
            assertThat(readOnly.supportsExactVersionReads()).isTrue();
            assertThat(readOnly.supportsReservedPut(destination)).isFalse();
            var existing = readOnly.headExactVersion(destination, "existing");
            try (var input = readOnly.openRevisionRange(destination, existing, 0, 1)) {
                assertThat(input.readAllBytes()).containsExactly(4);
            }
            var budget = new Budget();
            int writes = http.writes();
            int reads = http.managedReads();
            long roots = count(db, "managed_file_reference_roots");
            assertThatThrownBy(() -> publish(fixture, readOnly, destination, draft, budget))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unqualified");
            assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(roots);
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
            assertThat(budget.written).isZero();
            assertThat(budget.read).isZero();
            assertThat(http.writes()).isEqualTo(writes);
            assertThat(http.managedReads()).isEqualTo(reads);

            assertThat(accessor.supportsReservedPut(destination)).isTrue();
            var selection = publish(fixture, accessor, destination, draft, budget);
            assertThat(selection.object()).isEqualTo(fixture.receipt().object());
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(http.writes()).isEqualTo(writes + 1);
            assertThat(budget.written).isEqualTo(3);
            assertThat(budget.read).isEqualTo(3);
        }
    }

    @Test
    void providerSpecificTargetBoundRejectsBeforeAnyDurableStageReservation() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            // The legitimate generated reservation has a fixed UUID segment. This scoped root
            // permits exactly 1024 bytes in the generic identity, one byte beyond OSS's native bound.
            String sample = "publications/" + draft.object().tenantScope() + "/" + new UUID(0, 0);
            var configured = http.location("managed");
            String base = "managed/" + "a".repeat(1024 - 1 - sample.length() - "managed/".length());
            var destination = new ObjectLocation(configured.profile(), base);
            assertThat(destination.exactTarget(sample, 3).objectKey()).hasSize(1024);
            var attempt = open(db, destination, draft);
            var accessor = owner.accessor(destination.profile());
            var budget = new Budget();
            int writes = http.writes();
            long prepared = count(db, "stage_import_copy_receipts");
            long roots = count(db, "managed_file_reference_roots");
            assertThatThrownBy(() -> publish(attempt, accessor, destination, draft, budget))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte limit");
            assertThat(count(db, "stage_import_copy_receipts")).isEqualTo(prepared);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(roots);
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
            assertThat(http.writes()).isEqualTo(writes);
            assertThat(budget.written).isZero();
            assertThat(budget.read).isZero();
        }
    }

    @Test
    void providerMultipartTargetBoundRejectsBeforeDurablePreparationOrInitiation() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming,
                    new byte[(int) StageExactPublication.MAX_SINGLE_OBJECT_BYTES + 3]);
            String sample = "publications/" + draft.object().tenantScope() + "/" + new UUID(0, 0);
            var configured = http.location("managed");
            String base = "managed/" + "a".repeat(1024 - 1 - sample.length() - "managed/".length());
            var destination = new ObjectLocation(configured.profile(), base);
            assertThat(destination.exactTarget(sample, draft.object().size()).objectKey()).hasSize(1024);
            var attempt = open(db, destination, draft);
            var accessor = owner.accessor(destination.profile());
            var budget = new Budget();
            long prepared = count(db, "stage_import_copy_receipts");
            long roots = count(db, "managed_file_reference_roots");
            assertThatThrownBy(() -> publishMultipart(attempt, accessor, destination, draft, budget))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte limit");
            assertThat(count(db, "stage_import_copy_receipts")).isEqualTo(prepared);
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(roots);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isZero();
            assertThat(http.multipartInitiations()).isZero();
            assertThat(budget.written).isZero();
            assertThat(budget.read).isZero();
        }
    }

    @Test
    void singleDedupReturnsOnlyTheRetainedHistoricalWinner() throws Exception {
        retainedWinner(new byte[]{1, 2, 3});
    }

    @Test
    void multipartDedupReturnsOnlyTheRetainedHistoricalWinner() throws Exception {
        retainedWinner(multipartContent());
    }

    private void retainedWinner(byte[] bytes) throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var destination = http.location("managed");
            var incoming = http.location("incoming");
            var accessor = owner.accessor(destination.profile());
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, bytes);
            var first = open(db, destination, draft);
            var winner = publishForSize(first, accessor, destination, draft, new Budget());
            assertThat(http.managedExactHeads(winner.revision())).isOne();
            assertThat(http.managedLatestHeads()).isZero();

            // A legitimately aborted origin still retains its original exact private copy root.
            first.jobs().cancel(first.manifest().importId(), first.manifest().tenantId(), USER);
            first.store().closePredecessor(first.manifest().importId(), first.manifest().sha256(),
                    first.request().attempt(), DRAIN, USER, first.owner());
            assertThat(first.store().abort(first.manifest().importId(), first.manifest().sha256(), USER, first.owner())
                    .aborted()).isTrue();
            assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
            String path = destination.requireRevisionPath(StorageType.OSS, winner.revision());
            var current = accessor.put(destination, path, new ByteArrayInputStream(new byte[bytes.length]),
                    bytes.length, null);
            assertThat(current.immutableVersionId()).isNotEqualTo(winner.revision().versionId());

            var second = open(db, destination, draft);
            var secondBudget = new Budget();
            assertThat(publishForSize(second, accessor, destination, draft, secondBudget)).isEqualTo(winner);
            assertThat(http.managedExactHeads(winner.revision())).isEqualTo(2);
            assertThat(http.managedLatestHeads()).isZero();
            assertThat(secondBudget.read).isEqualTo(bytes.length);
            assertThat(count(db, "stage_import_exact_publication_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_verifications")).isEqualTo(2);
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();

            // A valid new candidate and current version are not evidence of the selected historical version.
            http.leaveHistoricalVersionUnavailable(winner.revision());
            var third = open(db, destination, draft);
            var thirdBudget = new Budget();
            assertThatThrownBy(() -> publishForSize(third, accessor, destination, draft, thirdBudget))
                    .isInstanceOfSatisfying(PangrovaException.class,
                            failure -> assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND));
            assertThat(http.managedExactHeads(winner.revision())).isEqualTo(3);
            assertThat(http.managedLatestHeads()).isZero();
            assertThat(thirdBudget.read).isEqualTo(bytes.length);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(3);
            assertThat(count(db, "stage_import_exact_publication_acks")).isEqualTo(3);
            assertThat(count(db, "stage_import_exact_publication_verifications")).isEqualTo(3);
            assertThat(count(db, "managed_file_reference_roots")).isEqualTo(3);
            assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(accessor.head(destination, path).immutableVersionId()).isEqualTo(current.immutableVersionId());
        }
    }

    private static StageExactPublication.Selection publishForSize(Attempt attempt, ObjectStoreAccessor accessor,
            ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        return draft.object().size() > StageExactPublication.MAX_SINGLE_OBJECT_BYTES
                ? publishMultipart(attempt, accessor, destination, draft, budget)
                : publish(attempt, accessor, destination, draft, budget);
    }

    @Test
    void canonicalEmptyObjectRetainsOriginalVersionAndVerifiesWithoutPayloadRead() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var owner = http.provider()) {
            var destination = http.location("managed");
            var incoming = http.location("incoming");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[0]);
            var fixture = open(db, destination, draft);
            var budget = new Budget();
            var accessor = owner.accessor(destination.profile());
            var selected = publish(fixture, accessor, destination, draft, budget);
            assertThat(selected.object().size()).isZero();
            assertThat(selected.object().checksum()).isEqualTo(Sha256Digests.sha256Hex(new byte[0]));
            assertThat(accessor.statRevision(destination, selected.revision()).size()).isZero();
            assertThat(budget.written).isZero();
            assertThat(budget.read).isZero();
            assertThat(http.largestRangeBytes()).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
        }
    }

    @Test
    void legacyPreparedReceiptCannotBeEnrolledAfterUpgradeAndOrdinaryLegacyVerificationStillWorks() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        var version = MigrationVersion.fromVersion("200");
        var inventory = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        var predecessor = Arrays.stream(inventory.info().all()).map(info -> info.getVersion())
                .filter(candidate -> candidate != null && candidate.compareTo(version) < 0)
                .max(MigrationVersion::compareTo).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration")
                .target(predecessor.getVersion()).load().migrate();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{1, 2});
            var fixture = open(db, destination, draft, StagePublicationMode.GOVERNED_CONTENT);
            fixture.store().prepare(fixture.request(), fixture.receipt(), USER, fixture.owner());
            var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                    .target("200").load();
            assertThat(upgraded.migrate().migrationsExecuted).isOne();
            upgraded.validate();
            assertThat(upgraded.migrate().migrationsExecuted).isZero();
            assertThatThrownBy(() -> fixture.store().exactPublication(fixture.request(), USER, fixture.owner())
                    .reserve(StageExactPublication.ReservationCandidate.prepare(
                            sourceOwner.accessor(destination.profile()), destination, fixture.receipt())))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
            assertThat(fixture.store().verify(fixture.request(), legacy(fixture.receipt()), USER, fixture.owner()))
                    .isEqualTo(legacy(fixture.receipt()));
        }
    }

    @Test
    void drainedStagePredecessorResumesOnlyUntouchedPartsOfOriginalUpload() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            byte[] bytes = multipartContent();
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, bytes);
            var first = open(db, destination, draft);
            var firstBudget = new Budget(8L * 1024 * 1024, false);
            try (var provider = http.provider()) {
                assertThatThrownBy(() -> publishMultipart(first, provider.accessor(destination.profile()),
                        destination, draft, firstBudget)).isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("fixture transfer stopped");
            }
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            var successor = afterDrain(first);
            var resumedBudget = new Budget();
            StageExactPublication.Selection selected;
            try (var provider = http.provider()) {
                selected = publishMultipart(successor, provider.accessor(destination.profile()), destination,
                        draft, resumedBudget);
            }
            assertThat(resumedBudget.written).isEqualTo(137);
            assertThat(resumedBudget.read).isEqualTo(bytes.length);
            assertThat(selected.object()).isEqualTo(draft.object());
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isOne();
            assertThat(http.largestRangeBytes()).isEqualTo(bytes.length);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            requireNoLegacyCompletion(successor);
        }
    }

    @Test
    void unknownCompletionNeverResumesOldUploadAndOriginalRootRemainsHeld() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, multipartContent());
            var first = open(db, destination, draft);
            http.omitCompletionVersion(true);
            try (var provider = http.provider()) {
                assertThatThrownBy(() -> publishMultipart(first, provider.accessor(destination.profile()),
                        destination, draft, new Budget())).isInstanceOfSatisfying(PangrovaException.class, failure ->
                                assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
            }
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
            assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
            assertThat(http.multipartCompletions()).isOne();
            var successor = afterDrain(first);
            http.omitCompletionVersion(false);
            try (var provider = http.provider()) {
                assertThat(publishMultipart(successor, provider.accessor(destination.profile()), destination,
                        draft, new Budget()).object()).isEqualTo(draft.object());
            }
            assertThat(http.multipartInitiations()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
            requireNoLegacyCompletion(successor);
        }
    }

    @Test
    void unknownInitiationAndPartRequireFreshDrainedTargetsWithoutInventedReceipts() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var accessor = provider.accessor(destination.profile());
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, multipartContent());
            var first = open(db, destination, draft);
            http.omitInitiationId(true);
            assertThatThrownBy(() -> publishMultipart(first, accessor, destination, draft, new Budget()))
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                            assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isZero();
            assertThat(http.multipartInitiations()).isOne();
            http.omitInitiationId(false);

            var second = afterDrain(first);
            http.omitPartEtag(true);
            assertThatThrownBy(() -> publishMultipart(second, accessor, destination, draft, new Budget()))
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                                assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isZero();
            assertThat(http.multipartParts()).isOne();
            http.omitPartEtag(false);

            var third = afterDrain(second);
            assertThat(publishMultipart(third, accessor, destination, draft, new Budget()).object())
                    .isEqualTo(draft.object());
            assertThat(http.multipartInitiations()).isEqualTo(3);
            assertThat(http.multipartParts()).isEqualTo(3);
            assertThat(http.multipartCompletions()).isOne();
            assertThat(count(db, "stage_import_exact_publication_reservations")).isEqualTo(3);
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(3);
            assertThat(count(db, "stage_import_exact_multipart_uploads")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isEqualTo(3);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        }
    }

    @Test
    void freshStageStoreAndProviderRecoverOriginalMultipartAcknowledgement() throws Exception {
        verifyHistoricalMultipartRecovery(MigratedPostgres.create());
    }

    void verifyHistoricalMultipartRecovery(DataSource db) throws Exception {
        try (var http = new StageExactOssFixture(directory); var source = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, multipartContent());
            var first = open(db, destination, draft);
            try (var writer = http.provider()) {
                // Stop just before readback, after the original completion ACK is durable.
                assertThatThrownBy(() -> publishMultipart(first, writer.accessor(destination.profile()),
                        destination, draft, new Budget(Long.MAX_VALUE, true)))
                        .isInstanceOf(IllegalStateException.class).hasMessage("fixture readback stopped");
            }
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();

            var original = acknowledgedRevision(db);
            try (var laterWriter = http.provider()) {
                String key = destination.requireRevisionPath(StorageType.OSS, original);
                var later = laterWriter.accessor(destination.profile()).put(destination, key,
                        new ByteArrayInputStream(new byte[]{42}), 1, "application/octet-stream");
                assertThat(later.path()).isEqualTo(key);
                assertThat(later.immutableVersionId()).isNotBlank().isNotEqualTo(original.versionId());
            }
            int writesBeforeRecovery = http.writes();
            int originalHeadsBeforeRecovery = http.managedExactHeads(original);

            // Reconstruct both JDBC adapters: only PostgreSQL retains the completed provider revision.
            var fence = new JdbcExecutionTransactionFence();
            var reopened = new JdbcStageImportStore(db, fence, new FixtureAuthority(), destination);
            var jobs = new JdbcStageImportJobStore(db, fence);
            var next = afterDrain(new Attempt(jobs, reopened, first.manifest(), first.owner(),
                    first.request(), first.receipt()));
            var budget = new Budget();
            try (var reader = http.provider()) {
                var selected = publishMultipart(next, reader.accessor(destination.profile()), destination, draft, budget);
                assertThat(selected.object()).isEqualTo(draft.object());
                assertThat(selected.revision()).isEqualTo(original);
            }
            assertThat(http.writes()).isEqualTo(writesBeforeRecovery);
            assertThat(http.managedExactHeads(original)).isGreaterThan(originalHeadsBeforeRecovery);
            assertThat(http.managedLatestHeads()).isZero();
            assertThat(budget.written).isZero();
            assertThat(budget.read).isEqualTo(draft.object().size());
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
        }
    }

    private static ExactObjectRevision acknowledgedRevision(DataSource db) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT r.provider,r.scope_sha256,r.object_key,a.version_id,r.content_bytes
                        FROM stage_import_exact_publication_reservations r
                        JOIN stage_import_exact_publication_acks a USING(publication_id)
                        """)) {
            assertThat(rows.next()).isTrue();
            var original = new ExactObjectRevision(StorageType.valueOf(rows.getString(1)), rows.getString(2),
                    rows.getString(3), rows.getString(4), rows.getLong(5));
            assertThat(rows.next()).isFalse();
            return original;
        }
    }

    @Test
    void durableOriginalCompleteAckResumesReadbackWithoutAnyRepeatWrite() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, multipartContent());
            var first = open(db, destination, draft);
            try (var provider = http.provider()) {
                var reader = ReadOnlyObjectStoreAccessor.of(provider.accessor(destination.profile()));
                assertThatThrownBy(() -> publishMultipart(first, reader, destination, draft, new Budget()))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("writer is unqualified");
                assertThat(count(db, "stage_import_exact_publication_reservations")).isZero();
                assertThat(count(db, "stage_import_exact_multipart_custody")).isZero();
                assertThat(http.multipartInitiations()).isZero();
                assertThatThrownBy(() -> publishMultipart(first, provider.accessor(destination.profile()),
                        destination, draft, new Budget(Long.MAX_VALUE, true)))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture readback stopped");
            }
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();
            var next = afterDrain(first);
            var budget = new Budget();
            try (var provider = http.provider()) {
                var reader = ReadOnlyObjectStoreAccessor.of(provider.accessor(destination.profile()));
                assertThat(reader.supportsReservedMultipart(destination)).isFalse();
                var selected = publishMultipart(next, reader, destination, draft, budget);
                assertThat(selected.object()).isEqualTo(draft.object());
            }
            assertThat(budget.written).isZero();
            assertThat(budget.read).isEqualTo(draft.object().size());
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
        }
    }

    @Test
    void upgradePreservesActualV200SingleSelectionAndDoesNotEnrollLegacyContent() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        var v200 = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("200").load();
        v200.migrate();
        try (var http = new StageExactOssFixture(directory); var sourceOwner = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var accessor = provider.accessor(destination.profile());
            var singleDraft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, new byte[]{5, 6});
            var single = open(db, destination, singleDraft);
            var selected = publish(single, accessor, destination, singleDraft, new Budget());
            var legacyDraft = sourceDraft(sourceOwner.accessor(incoming.profile()), incoming, multipartContent());
            var legacy = open(db, destination, legacyDraft, StagePublicationMode.GOVERNED_CONTENT);
            legacy.store().prepare(legacy.request(), legacy.receipt(), USER, legacy.owner());
            var v201 = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("201").load();
            assertThat(v201.migrate().migrationsExecuted).isOne();
            v201.validate();
            assertThat(v201.migrate().migrationsExecuted).isZero();
            assertThat(accessor.statRevision(destination, selected.revision()).size()).isEqualTo(2);
            try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                    SELECT transfer_kind,multipart_part_bytes,multipart_part_count
                    FROM stage_import_exact_publication_reservations WHERE publication_id=?
                    """)) {
                query.setObject(1, selected.publicationId());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo("SINGLE");
                    assertThat(rows.getObject(2)).isNull();
                    assertThat(rows.getObject(3)).isNull();
                }
            }
            assertThatThrownBy(() -> publishMultipart(legacy, accessor, destination, legacyDraft, new Budget()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(legacy.store().verify(legacy.request(), legacy(legacy.receipt()), USER, legacy.owner()))
                    .isEqualTo(legacy(legacy.receipt()));
            assertThat(count(db, "stage_import_exact_multipart_custody")).isZero();
            assertThat(http.multipartInitiations()).isZero();
        }
    }

    @Test
    void hundredGiBPlanIsDeterministicAndBoundedWithoutMaterializingPayload() {
        long bytes = 100L * 1024 * 1024 * 1024;
        var plan = StageExactMultipartPublication.Plan.of(bytes);
        assertThat(plan.partCount()).isLessThanOrEqualTo(10_000);
        assertThat(plan.partBytes()).isGreaterThanOrEqualTo(8L * 1024 * 1024);
        var last = plan.part(plan.partCount());
        assertThat(last.offset() + last.length()).isEqualTo(bytes);
        assertThat(plan).isEqualTo(StageExactMultipartPublication.Plan.of(bytes));
    }

    private static byte[] multipartContent() {
        var bytes = new byte[8 * 1024 * 1024 + 137];
        Arrays.fill(bytes, 0, 8 * 1024 * 1024, (byte) 19);
        Arrays.fill(bytes, 8 * 1024 * 1024, bytes.length, (byte) 29);
        return bytes;
    }

    private static Attempt afterDrain(Attempt original) {
        original.store().closePredecessor(original.manifest().importId(), original.manifest().sha256(),
                original.request().attempt(), DRAIN, USER, original.owner());
        return new Attempt(original.jobs(), original.store(), original.manifest(), original.owner(),
                request(original.store(), original.manifest(), original.owner()), original.receipt());
    }

    private static StageExactPublication.Selection publishMultipart(Attempt attempt, ObjectStoreAccessor accessor,
            ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        return StageExactMultipartPublication.publish(attempt.store().exactMultipartPublication(
                attempt.request(), USER, attempt.owner()), accessor, destination, attempt.receipt(), draft.path(), budget);
    }

    private Draft sourceDraft(ObjectStoreAccessor source, ObjectLocation incoming, byte[] bytes) throws IOException {
        String key = UUID.randomUUID().toString();
        var receipt = source.putReservedRevision(incoming, key, new ByteArrayInputStream(bytes), bytes.length, null);
        source.putReservedRevision(incoming, key, new ByteArrayInputStream(new byte[bytes.length]), bytes.length, null);
        var stat = source.statRevision(incoming, receipt);
        Path draft = Files.createTempFile(directory, "exact-stage-", ".draft");
        try (var output = Files.newOutputStream(draft)) {
            for (long offset = 0; offset < bytes.length;) {
                long size = Math.min(1024 * 1024L, bytes.length - offset);
                try (var input = source.openRevisionRange(incoming, receipt, offset, size)) {
                    assertThat(input.transferTo(output)).isEqualTo(size);
                }
                offset += size;
            }
        }
        var sourceEntry = new StageImportManifest.Source(key, receipt.versionId(), stat.etag(), bytes.length);
        return new Draft(draft, sourceEntry, new BlobObjectId(Sha256Digests.sha256Hex("tenant"),
                Sha256Digests.sha256Hex(bytes), bytes.length));
    }

    private static Attempt open(DataSource db, ObjectLocation destination, Draft draft) {
        return open(db, destination, draft, StagePublicationMode.EXACT_VERSIONED);
    }

    private static Attempt open(DataSource db, ObjectLocation destination, Draft draft, StagePublicationMode mode) {
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        var authority = new FixtureAuthority();
        var store = mode == StagePublicationMode.EXACT_VERSIONED
                ? new JdbcStageImportStore(db, fence, authority, destination)
                : new JdbcStageImportStore(db, fence, authority);
        var target = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "file"),
                "physical", "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, target, destination.revisionScopeSha256(), mode,
                StageSourceSelection.discoverCurrent(List.of(draft.source().relativePath())));
        jobs.submit(submission, USER);
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(submission.executionId(), "owner", "incarnation",
                Duration.ofMinutes(5)).orElseThrow();
        jobs.discover(submission.importId(), draft.source(), owner);
        var manifest = jobs.sealDiscovery(submission.importId(), owner).manifest().orElseThrow();
        store.seal(manifest, USER, owner);
        var request = request(store, manifest, owner, mode);
        var receipt = new StageImportManifest.CopyReceipt(request.sourceSha256(), draft.object(),
                manifest.backendSha256(), "application/octet-stream");
        return new Attempt(jobs, store, manifest, owner, request, receipt);
    }

    private static StageImportAccess.Request request(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner) {
        return request(store, manifest, owner, StagePublicationMode.EXACT_VERSIONED);
    }

    private static StageImportAccess.Request request(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner, StagePublicationMode mode) {
        var attempt = new StageImportAccess.Attempt(owner.executionId(), "task-" + UUID.randomUUID(),
                "worker", "worker-domain", "worker-i", owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), 1, System.currentTimeMillis() + 120_000, "a".repeat(64), mode);
        String source = manifest.sources().get(0).sha256();
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source, attempt,
                store.issue(manifest.importId(), manifest.sha256(), source, attempt, USER, owner));
        store.redeem(request, USER, owner);
        return request;
    }

    private static StageExactPublication.Selection publish(Attempt attempt, ObjectStoreAccessor accessor,
            ObjectLocation destination, Draft draft, Budget budget) throws IOException {
        return StageExactPublication.publish(attempt.store().exactPublication(attempt.request(), USER, attempt.owner()),
                accessor, destination, attempt.receipt(), draft.path(), budget);
    }

    private static void requireNoLegacyCompletion(Attempt attempt) {
        assertThatThrownBy(() -> attempt.store().prepare(attempt.request(), attempt.receipt(), USER, attempt.owner()))
                .isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> attempt.store().verify(attempt.request(), legacy(attempt.receipt()),
                USER, attempt.owner())).isInstanceOf(AccessDeniedException.class);
    }

    private static StageImportManifest.VerifiedCopy legacy(StageImportManifest.CopyReceipt receipt) {
        return new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/" + receipt.object().tenantScope()
                + "/" + "a".repeat(64) + "/" + receipt.object().checksum());
    }

    private static long count(DataSource source, String table) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private record Draft(Path path, StageImportManifest.Source source, BlobObjectId object) {}

    private record Attempt(JdbcStageImportJobStore jobs, JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner, StageImportAccess.Request request, StageImportManifest.CopyReceipt receipt) {}

    private static final class Budget implements StageExactPublication.Admission {
        private long read;
        private long written;
        private final long maxWrite;
        private final boolean stopReadback;

        Budget() { this(Long.MAX_VALUE, false); }

        Budget(long maxWrite, boolean stopReadback) {
            this.maxWrite = maxWrite;
            this.stopReadback = stopReadback;
        }

        @Override public void checkpoint() {}

        @Override public void reserveWrite(long bytes) {
            if (bytes > maxWrite - written) throw new IllegalStateException("fixture transfer stopped");
            written += bytes;
        }

        @Override public void reserveRead(long bytes) {
            if (stopReadback) throw new IllegalStateException("fixture readback stopped");
            read += bytes;
        }
    }

    /** Existing Stage current-authority interface with explicit isolated actor/exit fixtures; no public producer. */
    private static final class FixtureAuthority implements StageImportTransactionAuthority {
        @Override public void requireCurrent(Connection c, StageImportManifest manifest, UserIdentity actor) {
            if (!USER.equals(actor) || !manifest.tenantId().equals("tenant")) throw new AccessDeniedException("fixture");
        }
        @Override public void requireAttempt(Connection c, StageImportManifest m, StageImportAccess.Attempt attempt) {
            if (!attempt.workerId().equals("worker") || attempt.cleanupOnly()) throw new AccessDeniedException("fixture");
        }
        @Override public void requireVerified(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                StageImportManifest.VerifiedCopy receipt) {}
        @Override public java.util.Optional<StageImportAccess.JoinedExactPublication> requireJoined(
                Connection c, StageImportManifest m, StageImportAccess.Attempt a, String sourceSha256,
                byte[] result, boolean succeeded) {
            if (succeeded || !Arrays.equals(result, DRAIN)) throw new AccessDeniedException("fixture");
            return java.util.Optional.empty();
        }
        @Override public void requirePredecessorDrained(Connection c, StageImportManifest m,
                StageImportAccess.Attempt a, byte[] drain) {
            if (!Arrays.equals(drain, DRAIN)) throw new AccessDeniedException("fixture");
        }
        @Override public void requireBinding(Connection c, StageImportStore.State state,
                StageImportStore.StageWriteIntent binding, UserIdentity actor) {
            throw new AccessDeniedException("Private fixture has no child publication");
        }
        @Override public void requireCommitted(Connection c, StageImportStore.State state,
                StageImportStore.SnapshotPublication publication, UserIdentity actor) {
            throw new AccessDeniedException("Private fixture has no child publication");
        }
        @Override public void requireAborted(Connection c, StageImportStore.State state, UserIdentity actor) {}
    }
}
