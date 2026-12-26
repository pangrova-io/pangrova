package org.pangrova.testing.integration.control.file;

import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportBaseReader;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportAuthority;
import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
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
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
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
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.metadata.file.StageExactOssFixture.ResponseKind;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.table.api.ownership.TableReadAuthority;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.SourcePreparationRequest;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Existing Stage prepared/nonce/journal custodians with real PG and official OSS versioned positive I/O. */
class StageOriginalLateReceiptIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID PROFILE = UUID.randomUUID();
    private static final byte[] DRAIN = {1, 2};

    @TempDir
    Path directory;

    @Test
    void predecessorIssuanceReopensExactHistoricalOwnerWithoutClaimingPhysicalDrain() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var source = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var issued = openIssued(db, destination, draft, 120_000);
            var old = issued.attempt();
            var manifest = old.manifest();
            var attempt = old.request().attempt();
            int requests = http.requestCount();
            var original = old.store().predecessorIssuance(manifest.importId(), manifest.sha256(),
                    attempt, USER, old.owner());
            assertThat(original.attempt()).isEqualTo(attempt);
            assertThat(original.original().eventId()).isEqualTo(issued.eventId());
            assertThat(original.original().admissionSeal()).isEqualTo(issued.seal().toByteArray());
            assertThat(original.workerHost()).isEqualTo("localhost");
            assertThat(original.workerHttpPort()).isEqualTo(8080);
            assertThat(original.timestampMs()).isPositive();
            var anchors = new JdbcExecutionAnchorStore(db);
            assertThat(anchors.yield(old.owner())).isTrue();
            var successor = anchors.tryAcquire(manifest.executionId(), "successor", "next-incarnation",
                    Duration.ofMinutes(2)).orElseThrow();
            assertThat(successor.fencingToken()).isGreaterThan(old.owner().fencingToken());
            assertThatThrownBy(() -> old.store().predecessorIssuance(manifest.importId(), manifest.sha256(),
                    attempt, USER, old.owner())).isInstanceOf(
                            org.pangrova.query.api.exception.ExecutionOwnerLostException.class);
            assertThat(old.store().predecessorIssuance(manifest.importId(), manifest.sha256(),
                    attempt, USER, successor)).isEqualTo(original);
            var differentProcess = new StageImportAccess.Attempt(attempt.executionId(), attempt.taskId(),
                    attempt.workerId(), UUID.randomUUID().toString(), attempt.workerIncarnation(),
                    attempt.ownerId(), attempt.ownerIncarnation(), attempt.fencingToken(), attempt.controlEpoch(),
                    attempt.deadlineEpochMs(), attempt.admissionSha256(), attempt.publicationMode(), attempt.cleanupOnly());
            assertThatThrownBy(() -> old.store().predecessorIssuance(manifest.importId(), manifest.sha256(),
                    differentProcess, USER, successor)).isInstanceOf(AccessDeniedException.class);
            var otherActor = new UserIdentity("different", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
            assertThatThrownBy(() -> old.store().predecessorIssuance(manifest.importId(), manifest.sha256(),
                    attempt, otherActor, successor)).isInstanceOf(AccessDeniedException.class);
            assertThat(old.store().openAttempts(manifest.importId(), manifest.sha256(), USER, successor))
                    .containsExactly(attempt);
            assertThat(http.requestCount()).isEqualTo(requests);
        }
    }

    @Test
    void originalSingleAckAfterActualDeadlineIsRetainedWithoutActivePublication() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var issued = openIssued(db, destination, draft, 7_000);
            var old = issued.attempt();
            var gate = http.pauseManaged(ResponseKind.PUT);
            var actual = new AtomicReference<StageExactPublication.OriginalAcknowledgement>();
            var delegate = old.store().exactPublication(old.request(), USER, old.owner());
            StageExactPublication.Authority receiver = new StageExactPublication.Authority() {
                public StageExactPublication.Reservation reserve(StageExactPublication.ReservationCandidate candidate) {
                    return delegate.reserve(candidate);
                }
                public void acknowledge(StageExactPublication.OriginalAcknowledgement original) {
                    delegate.acknowledge(original);
                }
                public void retainLate(StageExactPublication.OriginalAcknowledgement original) {
                    actual.set(original);
                    delegate.retainLate(original);
                }
                public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback proof) {
                    return delegate.select(proof);
                }
            };
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(() -> StageExactPublication.publish(receiver,
                        provider.accessor(destination.profile()), destination, old.receipt(), draft.path(), new Budget()));
                assertThat(gate.awaitEntered(10)).isTrue();
                assertThat(actual.get()).isNull();
                assertThat(count(db, "stage_import_exact_receipt_issuances")).isOne();
                assertThat(count(db, "stage_import_exact_late_observations")).isZero();
                awaitDeadline(db, old.request().attempt().deadlineEpochMs());
                gate.release();
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(AccessDeniedException.class);
                assertThat(actual.get()).isNotNull();
                var original = actual.get();
                requireObservation(db, issued, original.reservation(), "SINGLE_PUT", 0, null, null,
                        null, null, original.revision().versionId());
                // The same producer can repeat the exact evidence, not the physical operation.
                receiver.retainLate(original);
                assertThat(count(db, "stage_import_exact_late_observations")).isOne();
                requireHeld(db, http);
                assertThat(http.writes()).isEqualTo(3); // two source fixture writes and the original managed PUT.
            } finally {
                gate.release();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void originalMultipartInitiationAckAfterOwnerYieldRemainsEvidenceOnly() throws Exception {
        assertMultipartLate(ResponseKind.INIT);
    }

    @Test
    void originalMultipartPartAckAfterOwnerYieldRemainsEvidenceOnly() throws Exception {
        assertMultipartLate(ResponseKind.PART);
    }

    @Test
    void originalMultipartCompleteAckAfterOwnerYieldRemainsEvidenceOnly() throws Exception {
        assertMultipartLate(ResponseKind.COMPLETE);
    }

    private void assertMultipartLate(ResponseKind kind) throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, multipartContent());
            var issued = openIssued(db, destination, draft, 120_000);
            var old = issued.attempt();
            var gate = http.pauseManaged(kind);
            var receiver = new MultipartReceiver(old.store().exactMultipartPublication(old.request(), USER, old.owner()));
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(() -> StageExactMultipartPublication.publish(receiver,
                        provider.accessor(destination.profile()), destination, old.receipt(), draft.path(), new Budget()));
                assertThat(gate.awaitEntered(20)).isTrue();
                assertThat(count(db, "stage_import_exact_receipt_issuances")).isOne();
                assertThat(count(db, "stage_import_exact_late_observations")).isZero();
                assertThat(new JdbcExecutionAnchorStore(db).yield(old.owner())).isTrue();
                gate.release();
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS)).hasCauseInstanceOf(RuntimeException.class);
                assertMultipartReceipt(db, issued, receiver, kind);
                assertThat(count(db, "stage_import_exact_multipart_custody")).isOne();
                requireHeld(db, http);
                assertThat(http.multipartInitiations()).isOne();
                assertThat(http.multipartParts()).isEqualTo(kind == ResponseKind.INIT ? 0
                        : kind == ResponseKind.PART ? 1 : 2);
                assertThat(http.multipartCompletions()).isEqualTo(kind == ResponseKind.COMPLETE ? 1 : 0);
                requireExpiredAnchor(db, old.owner());
            } finally {
                gate.release();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void resumedMultipartLatePartRetainsNewIssuedCustodyWithoutSettlingOriginalPendingPart() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var source = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, multipartContent());
            var issued = openIssued(db, destination, draft, 120_000);
            var first = issued.attempt();
            try (var provider = http.provider()) {
                assertThatThrownBy(() -> StageExactMultipartPublication.publish(
                        first.store().exactMultipartPublication(first.request(), USER, first.owner()),
                        provider.accessor(destination.profile()), destination, first.receipt(), draft.path(),
                        new Budget(8L * 1024 * 1024, false)))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture transfer stopped");
            }
            assertThat(first.store().predecessorIssuance(first.manifest().importId(), first.manifest().sha256(),
                    first.request().attempt(), USER, first.owner()).original().eventId()).isEqualTo(issued.eventId());
            // All prior local provider work actually joined before issuing the canonical predecessor seal.
            byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
            first.store().closePredecessor(first.manifest().importId(), first.manifest().sha256(),
                    first.request().attempt(), drain, USER, first.owner());
            assertThatThrownBy(() -> first.store().predecessorIssuance(first.manifest().importId(),
                    first.manifest().sha256(), first.request().attempt(), USER, first.owner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isOne();
            var successor = issueExisting(db, first.store(), first.jobs(), first.manifest(), first.owner(),
                    draft, 120_000);
            assertResumedLatePart(db, http, destination, draft, successor);
        }
    }

    private static void assertResumedLatePart(DataSource db, StageExactOssFixture http, ObjectLocation destination,
            Draft draft, IssuedAttempt successor) throws Exception {
        var current = successor.attempt();
        var gate = http.pauseManaged(ResponseKind.PART);
        var receiver = new MultipartReceiver(current.store().exactMultipartPublication(
                current.request(), USER, current.owner()));
        var executor = Executors.newSingleThreadExecutor();
        try (var provider = http.provider()) {
            var future = executor.submit(() -> StageExactMultipartPublication.publish(receiver,
                    provider.accessor(destination.profile()), destination, current.receipt(), draft.path(), new Budget()));
            assertThat(gate.awaitEntered(20)).isTrue();
            assertThat(count(db, "stage_import_exact_publication_reservations")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_custody")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isEqualTo(2);
            assertThat(new JdbcExecutionAnchorStore(db).yield(current.owner())).isTrue();
            gate.release();
            assertThatThrownBy(() -> future.get(15, TimeUnit.SECONDS)).hasCauseInstanceOf(RuntimeException.class);
            var actual = receiver.part.get();
            assertThat(actual).isNotNull();
            assertThat(actual.part().number()).isEqualTo(2);
            assertThat(actual.part().offset()).isEqualTo(8L * 1024 * 1024);
            assertThat(actual.part().length()).isEqualTo(137);
            requireObservation(db, successor, actual.reservation(), "PART", actual.part().number(),
                    actual.part().offset(), actual.part().length(), actual.upload().uploadId(),
                    actual.receipt().etag(), null);
            assertThat(count(db, "stage_import_exact_multipart_part_intents")).isEqualTo(2);
            assertThat(count(db, "stage_import_exact_multipart_part_acks")).isOne();
            assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isZero();
            requireHeld(db, http);
            requireExpiredAnchor(db, current.owner());
        } finally {
            gate.release();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void requireExpiredAnchor(DataSource db, ExecutionAnchor owner) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT expires_at<=clock_timestamp(),fencing_token FROM execution_anchor WHERE execution_id=?")) {
            query.setString(1, owner.executionId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getBoolean(1)).isTrue();
                assertThat(rows.getLong(2)).isEqualTo(owner.fencingToken());
            }
        }
    }

    private static void assertMultipartReceipt(DataSource db, IssuedAttempt issued, MultipartReceiver receiver,
            ResponseKind kind) throws Exception {
        switch (kind) {
            case INIT -> {
                var original = receiver.upload.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.reservation(), "MULTIPART_INIT", 0, null, null,
                        original.upload().uploadId(), null, null);
                assertThat(count(db, "stage_import_exact_multipart_uploads")).isZero();
                assertThat(count(db, "stage_import_exact_multipart_part_intents")).isZero();
                assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            }
            case PART -> {
                var original = receiver.part.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.reservation(), "PART", original.part().number(),
                        original.part().offset(), original.part().length(), original.upload().uploadId(),
                        original.receipt().etag(), null);
                assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
                assertThat(count(db, "stage_import_exact_multipart_part_intents")).isOne();
                assertThat(count(db, "stage_import_exact_multipart_part_acks")).isZero();
                assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isZero();
            }
            case COMPLETE -> {
                var original = receiver.completion.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.acknowledgement().reservation(), "COMPLETE", 0, null, null,
                        original.upload().uploadId(), null, original.acknowledgement().revision().versionId());
                assertThat(count(db, "stage_import_exact_multipart_uploads")).isOne();
                assertThat(count(db, "stage_import_exact_multipart_part_intents")).isEqualTo(2);
                assertThat(count(db, "stage_import_exact_multipart_part_acks")).isEqualTo(2);
                assertThat(count(db, "stage_import_exact_multipart_complete_intents")).isOne();
            }
            default -> throw new AssertionError("unexpected single PUT in multipart fixture");
        }
    }

    private static void requireHeld(DataSource db, StageExactOssFixture http) throws Exception {
        assertThat(count(db, "stage_import_exact_publication_acks")).isZero();
        assertThat(count(db, "stage_import_exact_publication_verifications")).isZero();
        assertThat(count(db, "managed_file_exact_publication_selection")).isZero();
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        assertThat(count(db, "stage_import_exact_late_observations")).isOne();
        assertThat(http.managedReads()).isZero();
    }

    private static final class MultipartReceiver implements StageExactMultipartPublication.Authority {
        private final StageExactMultipartPublication.Authority delegate;
        private final AtomicReference<StageExactMultipartPublication.OriginalUpload> upload = new AtomicReference<>();
        private final AtomicReference<StageExactMultipartPublication.OriginalPart> part = new AtomicReference<>();
        private final AtomicReference<StageExactMultipartPublication.OriginalCompletion> completion =
                new AtomicReference<>();

        MultipartReceiver(StageExactMultipartPublication.Authority delegate) { this.delegate = delegate; }
        public StageExactMultipartPublication.OpenProposal proposeOpen(StageImportManifest.CopyReceipt receipt,
                UUID freshId) { return delegate.proposeOpen(receipt, freshId); }
        public StageExactMultipartPublication.State admitOpen(StageExactMultipartPublication.OpenProposal proposed) {
            return delegate.admitOpen(proposed);
        }
        public void acknowledgeUpload(StageExactMultipartPublication.OriginalUpload original) {
            delegate.acknowledgeUpload(original);
        }
        public void issuePart(StageExactPublication.Reservation reservation,
                StageExactMultipartPublication.Part window) { delegate.issuePart(reservation, window); }
        public void acknowledgePart(StageExactMultipartPublication.OriginalPart original) {
            delegate.acknowledgePart(original);
        }
        public void freezeCompletion(StageExactPublication.Reservation reservation) {
            delegate.freezeCompletion(reservation);
        }
        public StageExactMultipartPublication.PartPage completionParts(StageExactPublication.Reservation reservation,
                int afterPart, int maxItems) { return delegate.completionParts(reservation, afterPart, maxItems); }
        public void acknowledgeCompletion(StageExactMultipartPublication.OriginalCompletion original) {
            delegate.acknowledgeCompletion(original);
        }
        public void retainLateUpload(StageExactMultipartPublication.OriginalUpload original) {
            upload.set(original);
            delegate.retainLateUpload(original);
        }
        public void retainLatePart(StageExactMultipartPublication.OriginalPart original) {
            part.set(original);
            delegate.retainLatePart(original);
        }
        public void retainLateCompletion(StageExactMultipartPublication.OriginalCompletion original) {
            completion.set(original);
            delegate.retainLateCompletion(original);
        }
        public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback proof) {
            return delegate.select(proof);
        }
    }

    @Test
    void actualCurrentOriginalAckStillUsesOnlyTheActiveLedger() throws Exception {
        var db = MigratedPostgres.create();
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{4, 5});
            var issued = openIssued(db, destination, draft, 120_000);
            var selected = publish(issued.attempt(), provider.accessor(destination.profile()), destination,
                    draft, new Budget());
            assertThat(selected.object()).isEqualTo(draft.object());
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isOne();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "stage_import_exact_publication_verifications")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
            assertThat(count(db, "stage_import_exact_late_observations")).isZero();
        }
    }

    @Test
    void preV202ActualSinglePublicationRemainsUnenrolledAfterUpgrade() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        var previous = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("201").load();
        previous.migrate();
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{7, 8});
            var current = MigratedPostgres.create();
            var old = open(current, destination, draft);
            var accessor = provider.accessor(destination.profile());
            var selected = publish(old, accessor, destination, draft, new Budget());
            seedOriginalPublication(current, db);
            var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("202").load();
            assertThat(upgraded.migrate().migrationsExecuted).isOne();
            upgraded.validate();
            assertThat(upgraded.migrate().migrationsExecuted).isZero();
            assertThat(accessor.statReservedRevision(destination, selected.revision()).size()).isEqualTo(2);
            try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                    SELECT late_receipt_cohort FROM stage_import_exact_publication_reservations
                    WHERE publication_id=?
                    """)) {
                query.setObject(1, selected.publicationId());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getBoolean(1)).isFalse();
                }
            }
            assertThat(count(db, "stage_import_exact_receipt_issuances")).isZero();
            assertThat(count(db, "stage_import_exact_late_observations")).isZero();
            assertThat(count(db, "stage_import_exact_publication_acks")).isOne();
            assertThat(count(db, "managed_file_exact_publication_selection")).isOne();
        }
    }

    // The current discovery writer needs the later rejection table. Exercise that writer on its
    // own schema, then use only V201 columns from the actual selected object as the historical fixture.
    private static void seedOriginalPublication(DataSource current, DataSource previous) throws java.sql.SQLException {
        try (var from = current.getConnection(); var into = previous.getConnection()) {
            into.setAutoCommit(false);
            for (String table : List.of("stage_import_manifests", "stage_import_manifest_sources",
                    "stage_import_copy_admissions", "stage_import_copy_receipts",
                    "stage_import_exact_publication_reservations", "stage_import_exact_publication_acks",
                    "stage_import_exact_publication_verifications", "managed_file_exact_publication_selection")) {
                try (var select = from.prepareStatement("SELECT row_to_json(t) FROM " + table + " t");
                        var rows = select.executeQuery();
                        var insert = into.prepareStatement("INSERT INTO " + table
                                + " SELECT * FROM json_populate_record(NULL::" + table + ", ?::json)")) {
                    assertThat(rows.next()).as(table).isTrue();
                    insert.setString(1, rows.getString(1));
                    assertThat(insert.executeUpdate()).as(table).isOne();
                    assertThat(rows.next()).as(table).isFalse();
                }
            }
            into.commit();
        }
    }

    private static void awaitDeadline(DataSource db, long deadline) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT extract(epoch FROM clock_timestamp())*1000>=?")) {
            query.setLong(1, deadline);
            org.awaitility.Awaitility.await().pollInSameThread().pollInterval(Duration.ofMillis(20))
                    .atMost(Duration.ofSeconds(15)).until(() -> {
                        try (var rows = query.executeQuery()) {
                            rows.next();
                            return rows.getBoolean(1);
                        }
                    });
        }
    }

    private static void requireObservation(DataSource db, IssuedAttempt issued,
            StageExactPublication.Reservation reservation, String kind, int part, Long offset, Long size,
            String upload, String etag, String version) throws Exception {
        var old = issued.attempt();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT r.import_id,r.source_sha256,r.tenant_id,r.provider,r.scope_sha256,r.object_key,r.content_bytes,
                       l.origin_nonce_sha256,l.operation_kind,l.part_number,l.part_offset_bytes,l.part_size_bytes,
                       l.upload_id,l.part_etag,l.version_id,i.issued_event_id,i.admission_seal
                FROM stage_import_exact_late_observations l
                JOIN stage_import_exact_publication_reservations r ON r.publication_id=l.publication_id
                JOIN stage_import_exact_receipt_issuances i ON i.publication_id=l.publication_id
                    AND i.origin_nonce_sha256=l.origin_nonce_sha256
                WHERE l.publication_id=?
                """)) {
            query.setObject(1, reservation.publicationId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getObject(1, UUID.class)).isEqualTo(old.manifest().importId());
                assertThat(rows.getString(2)).isEqualTo(old.receipt().sourceSha256());
                assertThat(rows.getString(3)).isEqualTo(old.manifest().tenantId());
                assertThat(rows.getString(4)).isEqualTo(reservation.target().provider().name());
                assertThat(rows.getString(5)).isEqualTo(reservation.target().scopeSha256());
                assertThat(rows.getString(6)).isEqualTo(reservation.target().objectKey());
                assertThat(rows.getLong(7)).isEqualTo(reservation.target().sizeBytes());
                assertThat(rows.getString(8)).isEqualTo(Sha256Digests.sha256Hex(
                        java.util.Base64.getUrlDecoder().decode(old.request().ticket().bearer())));
                assertThat(rows.getString(9)).isEqualTo(kind);
                assertThat(rows.getInt(10)).isEqualTo(part);
                assertThat(rows.getObject(11, Long.class)).isEqualTo(offset);
                assertThat(rows.getObject(12, Long.class)).isEqualTo(size);
                assertThat(rows.getString(13)).isEqualTo(upload);
                assertThat(rows.getString(14)).isEqualTo(etag);
                assertThat(rows.getString(15)).isEqualTo(version);
                assertThat(rows.getObject(16, UUID.class)).isEqualTo(issued.eventId());
                var seal = TaskAdmissionSealRequest.parseFrom(rows.getBytes(17));
                CanonicalTaskAdmissionSeals.validate(seal, old.request().attempt().taskId());
                assertThat(seal).isEqualTo(issued.seal());
                assertThat(rows.next()).isFalse();
            }
        }
    }

    record IssuedAttempt(Attempt attempt, UUID eventId, TaskAdmissionSealRequest seal, StageResourceGrant grant,
                         SourcePreparationRequest command) {}

    private static IssuedAttempt openIssued(DataSource db, ObjectLocation destination, Draft draft,
            long deadlineWindow) {
        return openIssuedOriginal(db, destination, "profile", draft.source(), draft.object(), deadlineWindow);
    }

    static IssuedAttempt openIssuedOriginal(DataSource db, ObjectLocation destination, String sourceProfile,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow) {
        return openIssuedOriginal(db, destination, sourceProfile, original, content, deadlineWindow, true);
    }

    static IssuedAttempt openIssuedOriginal(DataSource db, ObjectLocation destination, String sourceProfile,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem) {
        return openIssuedOriginal(db, destination, sourceProfile, original, content, deadlineWindow, redeem,
                fixtureWorkerIdentity());
    }

    static IssuedAttempt openIssuedOriginal(DataSource db, ObjectLocation destination, String sourceProfile,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem,
            WorkerExecutionIdentity actualWorker) {
        return openIssuedSources(db, destination, sourceProfile, List.of(original), original, content,
                deadlineWindow, redeem, actualWorker);
    }

    static IssuedAttempt openIssuedSources(DataSource db, ObjectLocation destination, String sourceProfile,
            List<StageImportManifest.Source> originals, StageImportManifest.Source selected,
            BlobObjectId content, long deadlineWindow) {
        return openIssuedSources(db, destination, sourceProfile, originals, selected, content,
                deadlineWindow, false, fixtureWorkerIdentity());
    }

    private static IssuedAttempt openIssuedSources(DataSource db, ObjectLocation destination, String sourceProfile,
            List<StageImportManifest.Source> originals, StageImportManifest.Source selected,
            BlobObjectId content, long deadlineWindow, boolean redeem, WorkerExecutionIdentity actualWorker) {
        var opened = openManifest(db, destination, sourceProfile, originals);
        return issueExistingSource(db, opened.store(), opened.jobs(), opened.manifest(), opened.owner(),
                selected, content, deadlineWindow, redeem, actualWorker);
    }

    record OpenedManifest(JdbcStageImportJobStore jobs, JdbcStageImportStore store,
                          StageImportManifest manifest, ExecutionAnchor owner) {}

    /** Actual immutable discovery/ownership with no issued Worker or nonce yet. */
    static OpenedManifest openManifest(DataSource db, ObjectLocation destination, String sourceProfile,
            List<StageImportManifest.Source> originals) {
        return openManifestAtBase(db, destination, sourceProfile, originals, 0);
    }

    /** Local format oracle supplies the actual selected base; no Pangrova catalog acceptance is simulated. */
    static OpenedManifest openManifestAtBase(DataSource db, ObjectLocation destination, String sourceProfile,
            List<StageImportManifest.Source> originals, long selectedFormatBase) {
        var opened = discoverManifestAtBase(db, destination, sourceProfile, originals, selectedFormatBase);
        opened.store().seal(opened.manifest(), USER, opened.owner());
        return opened;
    }

    /** Same boundary as the end of the production discovery pass, before the first private seal. */
    static OpenedManifest discoverManifestAtBase(DataSource db, ObjectLocation destination, String sourceProfile,
            List<StageImportManifest.Source> originals, long selectedFormatBase) {
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        // Actual production issuance check; the unrelated subject/catalog fixture is never exercised.
        var current = new StageImportCurrentAuthority(new StageImportCurrentAuthority.Dependencies(
                null, null, null, null, null, null, null, StageSubjectGuard.PUBLICATION_TRANSACTION),
                new JdbcStageImportBaseReader(db),
                unusedCatalogs(), destination.revisionScopeSha256(), StagePublicationMode.EXACT_VERSIONED);
        var real = new JdbcStageImportAuthority(current);
        var store = new JdbcStageImportStore(db, fence, new FixtureAuthority(real), destination);
        var target = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "file"),
                "physical", "catalog-incarnation", 1, selectedFormatBase);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", STAGE,
                Instant.EPOCH, sourceProfile, PROFILE, 1, target, destination.revisionScopeSha256(), StagePublicationMode.EXACT_VERSIONED,
                StageSourceSelection.discoverCurrent(originals.stream().map(StageImportManifest.Source::relativePath).toList()));
        jobs.submit(submission, USER);
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(submission.executionId(), "owner", "incarnation",
                Duration.ofMinutes(5)).orElseThrow();
        originals.forEach(source -> jobs.discover(submission.importId(), source, owner));
        var manifest = jobs.sealDiscovery(submission.importId(), owner).manifest().orElseThrow();
        return new OpenedManifest(jobs, store, manifest, owner);
    }

    private static IssuedAttempt issueExisting(DataSource db, JdbcStageImportStore store,
            JdbcStageImportJobStore jobs, StageImportManifest manifest, ExecutionAnchor owner, Draft draft,
            long deadlineWindow) {
        return issueExistingSource(db, store, jobs, manifest, owner, draft.source(), draft.object(), deadlineWindow);
    }

    static IssuedAttempt issueExistingSource(DataSource db, JdbcStageImportStore store,
            JdbcStageImportJobStore jobs, StageImportManifest manifest, ExecutionAnchor owner,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow) {
        return issueExistingSource(db, store, jobs, manifest, owner, original, content, deadlineWindow, true);
    }

    static IssuedAttempt issueExistingSource(DataSource db, JdbcStageImportStore store,
            JdbcStageImportJobStore jobs, StageImportManifest manifest, ExecutionAnchor owner,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem) {
        return issueExistingSource(db, store, jobs, manifest, owner, original, content, deadlineWindow, redeem,
                fixtureWorkerIdentity());
    }

    private static IssuedAttempt issueExistingSource(DataSource db, JdbcStageImportStore store,
            JdbcStageImportJobStore jobs, StageImportManifest manifest, ExecutionAnchor owner,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem,
            WorkerExecutionIdentity actualWorker) {
        return issueExistingSource(store, jobs, manifest, owner, original, content, deadlineWindow, redeem,
                actualWorker, event -> {
                    var config = new StateJournalConfig("JDBC", null, 100, 50, 24, 1000);
                    try (var journal = new JdbcQueryStateJournal(db, config)) {
                        journal.appendTaskIssuancesSync(List.of(event));
                    }
                });
    }

    static IssuedAttempt issuePredecessorSource(DataSource db, OpenedManifest opened,
            StageImportManifest.Source source, BlobObjectId content) {
        return issueExistingSource(opened.store(), opened.jobs(), opened.manifest(), opened.owner(), source,
                content, 120_000, false, fixtureWorkerIdentity(), event -> StagePredecessorIssuance.insert(db, event));
    }

    private static IssuedAttempt issueExistingSource(JdbcStageImportStore store,
            JdbcStageImportJobStore jobs, StageImportManifest manifest, ExecutionAnchor owner,
            StageImportManifest.Source original, BlobObjectId content, long deadlineWindow, boolean redeem,
            WorkerExecutionIdentity actualWorker, java.util.function.Consumer<TaskStateEvent> persist) {
        long deadline = System.currentTimeMillis() + deadlineWindow;
        String task = "stage-oracle-" + UUID.randomUUID();
        String domain = actualWorker.getAdmissionDomainId();
        String incarnation = actualWorker.getIncarnationId();
        String source = original.sha256();
        var scope = new StageImportSourceHttp.Scope("tenant", "alice", manifest.importId(), manifest.sha256(),
                source, manifest.executionId(), task, "worker", domain, incarnation, owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken(), 1, deadline, StagePublicationMode.EXACT_VERSIONED, false);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(manifest.executionId()).setTaskId(task)
                .setPlanEpoch(1).setFencingToken((1L << 32) | 1L).setControlEpoch(1)
                .setWorkerExecutionIdentity(actualWorker)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        long bytes = content.size();
        var command = SourcePreparationRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setSourceCommandSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(scope.commandSha256()))))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(task + ":prepare").setCpuSlots(1)
                        .setJvmHeapBytes(StageImportManifest.preparationHeapBytes(bytes, false))
                        .setObjectStoreReadBytes(bytes * 2).setObjectStoreWriteBytes(bytes).setSpillBytes(bytes))
                .setDeadlineEpochMs(deadline).build();
        var checksum = ProtocolChecksums.sha256(command.toByteArray());
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(command.getProtocol()).setAttempt(command.getAttempt())
                .setDeadlineEpochMs(deadline).setCanonicalRequestChecksum(checksum).build();
        CanonicalTaskAdmissionSeals.validate(seal, task);
        var context = JournalEventContext.create(System.currentTimeMillis(), owner.ownerId());
        var event = new TaskStateEvent(context, manifest.executionId(), task, "worker", "SCHEDULED", 0, 0,
                new TaskIssuance("localhost", 8080, owner.ownerIncarnation(), owner.fencingToken(), seal.toByteArray()));
        persist.accept(event);
        var stageAttempt = new StageImportAccess.Attempt(manifest.executionId(), task, "worker", domain, incarnation,
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1, deadline,
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), StagePublicationMode.EXACT_VERSIONED);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source, stageAttempt,
                store.issue(manifest.importId(), manifest.sha256(), source, stageAttempt, USER, owner));
        if (redeem) store.redeem(request, USER, owner);
        var receipt = new StageImportManifest.CopyReceipt(source, content, manifest.backendSha256(),
                "application/octet-stream");
        return new IssuedAttempt(new Attempt(jobs, store, manifest, owner, request, receipt),
                context.eventId(), seal, command.getResourceGrant(), command);
    }

    private static WorkerExecutionIdentity fixtureWorkerIdentity() {
        return WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(UUID.randomUUID().toString())
                .setIncarnationId(UUID.randomUUID().toString()).build();
    }

    private static CatalogReadAccess unusedCatalogs() {
        return new CatalogReadAccess() {
            public CatalogHandle getCatalog(String name) { throw new AssertionError("not exercised"); }
            public ConnectorMetadata metadataForQuery(String name, ConnectorSession session) {
                throw new AssertionError("not exercised");
            }
            public TableReadAuthority tableControl() { throw new AssertionError("not exercised"); }
        };
    }

    private static byte[] multipartContent() {
        var bytes = new byte[8 * 1024 * 1024 + 137];
        Arrays.fill(bytes, 0, 8 * 1024 * 1024, (byte) 19);
        Arrays.fill(bytes, 8 * 1024 * 1024, bytes.length, (byte) 29);
        return bytes;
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
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        var store = new JdbcStageImportStore(db, fence, new FixtureAuthority(), destination);
        var target = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "file"),
                "physical", "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, target, destination.revisionScopeSha256(), StagePublicationMode.EXACT_VERSIONED,
                StageSourceSelection.discoverCurrent(List.of(draft.source().relativePath())));
        jobs.submit(submission, USER);
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(submission.executionId(), "owner", "incarnation",
                Duration.ofMinutes(5)).orElseThrow();
        jobs.discover(submission.importId(), draft.source(), owner);
        var manifest = jobs.sealDiscovery(submission.importId(), owner).manifest().orElseThrow();
        store.seal(manifest, USER, owner);
        var request = request(store, manifest, owner);
        var receipt = new StageImportManifest.CopyReceipt(request.sourceSha256(), draft.object(),
                manifest.backendSha256(), "application/octet-stream");
        return new Attempt(jobs, store, manifest, owner, request, receipt);
    }

    private static StageImportAccess.Request request(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner) {
        var attempt = new StageImportAccess.Attempt(owner.executionId(), "task-" + UUID.randomUUID(),
                "worker", "worker-domain", "worker-i", owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), 1, System.currentTimeMillis() + 120_000, "a".repeat(64), StagePublicationMode.EXACT_VERSIONED);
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

    private static long count(DataSource source, String table) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    private record Draft(Path path, StageImportManifest.Source source, BlobObjectId object) {}

    record Attempt(JdbcStageImportJobStore jobs, JdbcStageImportStore store, StageImportManifest manifest,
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

    static JdbcStageImportStore exactOrchestrationStore(DataSource db, ObjectLocation destination,
            ManagedFileCapabilityKeyring keys) {
        var current = new StageImportCurrentAuthority(new StageImportCurrentAuthority.Dependencies(
                null, null, null, null, null, null, null, StageSubjectGuard.PUBLICATION_TRANSACTION),
                new JdbcStageImportBaseReader(db),
                unusedCatalogs(), destination.revisionScopeSha256(),
                StagePublicationMode.EXACT_VERSIONED);
        var real = new JdbcStageImportAuthority(current);
        return new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), new FixtureAuthority(real, keys),
                destination);
    }

    static JdbcStageImportStore exactIntentStore(DataSource db, ObjectLocation destination,
            ManagedFileCapabilityKeyring keys) {
        return new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), new FixtureAuthority(null, keys),
                destination);
    }

    /** Existing Stage current-authority interface with explicit isolated actor/exit fixtures; no public producer. */
    private static final class FixtureAuthority implements StageImportTransactionAuthority {
        private final JdbcStageImportAuthority issuance;
        private final ManagedFileCapabilityKeyring exactKeys;

        FixtureAuthority() { this(null); }
        FixtureAuthority(JdbcStageImportAuthority issuance) { this(issuance, null); }
        FixtureAuthority(JdbcStageImportAuthority issuance, ManagedFileCapabilityKeyring exactKeys) {
            this.issuance = issuance;
            this.exactKeys = exactKeys;
        }

        @Override public void requireCurrent(Connection c, StageImportManifest manifest, UserIdentity actor) {
            if (!USER.equals(actor) || !manifest.tenantId().equals("tenant")) throw new AccessDeniedException("fixture");
        }
        @Override public void requireAttempt(Connection c, StageImportManifest m, StageImportAccess.Attempt attempt)
                throws java.sql.SQLException {
            if (!attempt.workerId().equals("worker") || attempt.cleanupOnly()) throw new AccessDeniedException("fixture");
            if (issuance != null) issuance.requireAttempt(c, m, attempt);
        }
        @Override public java.util.Optional<StageImportAccess.OriginalIssuance> originalIssuance(
                Connection c, StageImportManifest m, StageImportAccess.Attempt attempt) throws java.sql.SQLException {
            return issuance == null ? java.util.Optional.empty() : issuance.originalIssuance(c, m, attempt);
        }
        @Override public StageImportAccess.PredecessorIssuance predecessorIssuance(Connection connection,
                StageImportManifest manifest, StageImportAccess.Attempt predecessor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no predecessor issuance authority");
            return issuance.predecessorIssuance(connection, manifest, predecessor);
        }
        @Override public void requireFrozenReadIssuance(Connection connection, StageImportManifest manifest,
                StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
                ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen read issuance authority");
            issuance.requireFrozenReadIssuance(connection, manifest, frozen, issue, anchor);
        }
        @Override public void claimFrozenReadIssuance(Connection connection, StageImportManifest manifest,
                StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
                ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen read claim authority");
            issuance.claimFrozenReadIssuance(connection, manifest, frozen, issue, anchor);
        }
        @Override public void requireClaimedFrozenRead(Connection connection, StageImportManifest manifest,
                StageImportStore.StageWriteIntent binding, StageImportAccess.FrozenReadIssue issue,
                ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen read claim authority");
            issuance.requireClaimedFrozenRead(connection, manifest, binding, issue, anchor);
        }

        @Override public void recordFrozenReadback(Connection connection, StageImportManifest manifest,
                StageImportStore.FrozenExactIntent frozen, StageImportAccess.FrozenReadIssue issue,
                long verifiedBytes, ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen readback authority");
            issuance.recordFrozenReadback(connection, manifest, frozen, issue, verifiedBytes, anchor);
        }

        @Override public void recordFrozenReadStoppedBeforeStorage(Connection connection,
                StageImportManifest manifest, StageImportStore.StageWriteIntent binding,
                StageImportAccess.FrozenReadIssue issue, ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen stop receipt authority");
            issuance.recordFrozenReadStoppedBeforeStorage(connection, manifest, binding, issue, anchor);
        }

        @Override public void recordFrozenReadStoppedAfterStorageJoined(Connection connection,
                StageImportManifest manifest, StageImportStore.StageWriteIntent binding,
                StageImportAccess.FrozenReadIssue issue, ExecutionAnchor anchor) throws java.sql.SQLException {
            if (issuance == null) throw new AccessDeniedException("Fixture has no frozen storage exit authority");
            issuance.recordFrozenReadStoppedAfterStorageJoined(connection, manifest, binding, issue, anchor);
        }

        @Override public void requireVerified(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                StageImportManifest.VerifiedCopy receipt) {}
        @Override public java.util.Optional<StageImportAccess.JoinedExactPublication> requireJoined(
                Connection c, StageImportManifest m, StageImportAccess.Attempt a, String sourceSha256,
                byte[] result, boolean succeeded) throws java.sql.SQLException {
            if (issuance != null) return issuance.requireJoined(c, m, a, sourceSha256, result, succeeded);
            if (succeeded || !Arrays.equals(result, DRAIN)) throw new AccessDeniedException("fixture");
            return java.util.Optional.empty();
        }
        @Override public void requirePredecessorDrained(Connection c, StageImportManifest m,
                StageImportAccess.Attempt a, byte[] drain) throws java.sql.SQLException {
            if (issuance != null) {
                issuance.requirePredecessorDrained(c, m, a, drain);
            } else if (!Arrays.equals(drain, DRAIN)) {
                throw new AccessDeniedException("fixture");
            }
        }
        @Override public void requireExactIntent(Connection c, StageImportStore.State state,
                StageImportStore.FrozenExactIntent intent, List<StageImportManifest.JoinedExactCopy> joined,
                UserIdentity actor, boolean initial) throws java.sql.SQLException {
            StageExactIntentFixture.requireCurrentIntent(c, state, intent, joined, exactKeys, initial);
        }

        @Override public void requireCurrentFrozenWriteBase(Connection c, StageImportManifest manifest,
                StageImportStore.StageWriteIntent binding, UserIdentity actor) throws java.sql.SQLException {
            if (issuance == null || exactKeys == null) throw new AccessDeniedException("No test write authority");
            requireCurrent(c, manifest, actor);
            StageExactIntentFixture.requireOriginalWriteBase(c, manifest, binding);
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
