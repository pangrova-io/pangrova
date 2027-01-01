package org.pangrova.testing.integration.control.file;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.metadata.file.StageExactOssFixture;
import org.pangrova.metadata.file.StageExactOssFixture.ResponseKind;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.storage.ExactManagedPublicationCodec;
import org.pangrova.protocol.v2.PreparedFileSource;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.testing.integration.control.file.MetaExactIssuer.Attempt;
import org.pangrova.testing.integration.control.file.MetaExactIssuer.IssuedAttempt;

/** Existing Stage prepared/nonce/journal custodians with enrolled Meta and official OSS versioned positive I/O. */
class StageOriginalLateReceiptIntegrationTest {
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    @TempDir
    Path directory;

    @Test
    void predecessorIssuanceReopensExactHistoricalOwnerWithoutClaimingPhysicalDrain() throws Exception {
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var db = new MetaExactIssuer(directory, http.location("managed"))) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var issued = db.start("profile", draft.source(), draft.object(), 120_000, true);
            var old = issued.attempt();
            var manifest = old.manifest();
            var attempt = old.request().attempt();
            int requests = http.requestCount();
            var original = db.role.journal().predecessor(manifest,
                    attempt, USER, old.owner());
            assertThat(original.attempt()).isEqualTo(attempt);
            assertThat(original.original().eventId()).isEqualTo(issued.eventId());
            assertThat(original.original().admissionSeal()).isEqualTo(issued.seal().toByteArray());
            assertThat(original.workerHost()).isEqualTo("localhost");
            assertThat(original.workerHttpPort()).isEqualTo(8090);
            assertThat(original.timestampMs()).isPositive();
            var successor = db.replace(old);
            assertThat(successor.fencingToken()).isGreaterThan(old.owner().fencingToken());
            assertThatThrownBy(() -> db.role.journal().predecessor(manifest,
                    attempt, USER, old.owner())).isInstanceOf(
                            AccessDeniedException.class);
            assertThat(db.role.journal().predecessor(manifest,
                    attempt, USER, successor)).isEqualTo(original);
            var differentProcess = new StageImportAccess.Attempt(attempt.executionId(), attempt.taskId(),
                    attempt.workerId(), UUID.randomUUID().toString(), attempt.workerIncarnation(),
                    attempt.ownerId(), attempt.ownerIncarnation(), attempt.fencingToken(), attempt.controlEpoch(),
                    attempt.deadlineEpochMs(), attempt.admissionSha256(), attempt.publicationMode(), attempt.cleanupOnly());
            assertThatThrownBy(() -> db.role.journal().predecessor(manifest,
                    differentProcess, USER, successor)).isInstanceOf(AccessDeniedException.class);
            var otherActor = new UserIdentity("different", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
            assertThatThrownBy(() -> db.role.journal().predecessor(manifest,
                    attempt, otherActor, successor)).isInstanceOf(AccessDeniedException.class);
            assertThat(db.role.journal().open(manifest, USER, successor))
                    .containsExactly(attempt);
            assertThat(http.requestCount()).isEqualTo(requests);
        }
    }

    @Test
    void originalSingleAckAfterActualDeadlineIsRetainedWithoutActivePublication() throws Exception {
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var db = new MetaExactIssuer(directory, http.location("managed"));
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{1, 2, 3});
            var issued = db.start("profile", draft.source(), draft.object(), 7_000, true);
            var old = issued.attempt();
            var gate = http.pauseManaged(ResponseKind.PUT);
            var actual = new AtomicReference<StageExactPublication.OriginalAcknowledgement>();
            var delegate = db.producer(old);
            StageExactPublication.Authority receiver = new StageExactPublication.Authority() {
                public StageExactPublication.SingleState reserve(StageExactPublication.ReservationCandidate candidate) {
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
                assertThat(db.status(old).lateKind()).isZero();
                assertThat(db.status(old).predecessors()).isEmpty();
                awaitDeadline(db, old);
                gate.release();
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(AccessDeniedException.class);
                assertThat(actual.get()).isNotNull();
                var original = actual.get();
                requireObservation(db, issued, original.reservation(), "SINGLE_PUT", 0, null, null,
                        null, null, original.revision().versionId());
                // The same producer can repeat the exact evidence, not the physical operation.
                receiver.retainLate(original);
                assertThat(db.status(old).lateKind()).isEqualTo(3);
                requireHeld(db, old, http);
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
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var db = new MetaExactIssuer(directory, http.location("managed"));
                var provider = http.provider()) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, multipartContent());
            var issued = db.start("profile", draft.source(), draft.object(), 120_000, true);
            var old = issued.attempt();
            var gate = http.pauseManaged(kind);
            var receiver = new MultipartReceiver(db.producer(old));
            var executor = Executors.newSingleThreadExecutor();
            try {
                var result = executor.submit(() -> StageExactMultipartPublication.publish(receiver,
                        provider.accessor(destination.profile()), destination, old.receipt(), draft.path(), new Budget()));
                assertThat(gate.awaitEntered(20)).isTrue();
                assertThat(db.status(old).lateKind()).isZero();
                assertThat(db.status(old).predecessors()).isEmpty();
                db.replace(old);
                gate.release();
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS)).hasCauseInstanceOf(RuntimeException.class);
                assertMultipartReceipt(db, issued, receiver, kind);
                requireHeld(db, old, http);
                assertThat(http.multipartInitiations()).isOne();
                assertThat(http.multipartParts()).isEqualTo(kind == ResponseKind.INIT ? 0
                        : kind == ResponseKind.PART ? 1 : 2);
                assertThat(http.multipartCompletions()).isEqualTo(kind == ResponseKind.COMPLETE ? 1 : 0);
                requireFenced(db, old);
            } finally {
                gate.release();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void resumedMultipartLatePartRetainsNewIssuedCustodyWithoutSettlingOriginalPendingPart() throws Exception {
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var db = new MetaExactIssuer(directory, http.location("managed"))) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, multipartContent());
            var issued = db.start("profile", draft.source(), draft.object(), 120_000, true);
            var first = issued.attempt();
            try (var provider = http.provider()) {
                assertThatThrownBy(() -> StageExactMultipartPublication.publish(
                        db.producer(first),
                        provider.accessor(destination.profile()), destination, first.receipt(), draft.path(),
                        new Budget(8L * 1024 * 1024, false)))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("fixture transfer stopped");
            }
            assertThat(db.role.journal().predecessor(first.manifest(),
                    first.request().attempt(), USER, first.owner()).original().eventId()).isEqualTo(issued.eventId());
            // All prior local provider work actually joined before issuing the canonical predecessor seal.
            byte[] drain = CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray();
            db.role.journal().drained(first.manifest(),
                    first.request().attempt(), drain, USER, first.owner());
            assertThatThrownBy(() -> db.role.journal().predecessor(first.manifest(), first.request().attempt(), USER, first.owner()))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(db.status(first).parts()).isOne();
            assertThat(db.status(first).predecessors()).isEmpty();
            var successor = db.issue(first.manifest(), first.owner(), draft.source(), draft.object(), 120_000, true);
            assertResumedLatePart(db, http, destination, draft, successor);
        }
    }

    private static void assertResumedLatePart(MetaExactIssuer db, StageExactOssFixture http, ObjectLocation destination,
            Draft draft, IssuedAttempt successor) throws Exception {
        var current = successor.attempt();
        var gate = http.pauseManaged(ResponseKind.PART);
        var receiver = new MultipartReceiver(db.producer(current));
        var executor = Executors.newSingleThreadExecutor();
        try (var provider = http.provider()) {
            var future = executor.submit(() -> StageExactMultipartPublication.publish(receiver,
                    provider.accessor(destination.profile()), destination, current.receipt(), draft.path(), new Budget()));
            assertThat(gate.awaitEntered(20)).isTrue();
            assertThat(db.status(current).predecessors()).hasSize(1);
            assertThat(db.status(current).task()).isEqualTo(current.request().attempt().taskId());
            db.replace(current);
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
            assertThat(http.multipartInitiations()).isOne();
            assertThat(http.multipartParts()).isEqualTo(2);
            assertThat(http.multipartCompletions()).isZero();
            requireHeld(db, current, http);
            requireFenced(db, current);
        } finally {
            gate.release();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void requireFenced(MetaExactIssuer db, Attempt expired) {
        assertThatThrownBy(() -> db.status(expired)).isInstanceOf(AccessDeniedException.class);
        assertThat(db.reader(expired).fencingToken()).isGreaterThan(expired.owner().fencingToken());
    }

    private static void assertMultipartReceipt(MetaExactIssuer db, IssuedAttempt issued, MultipartReceiver receiver,
            ResponseKind kind) throws Exception {
        switch (kind) {
            case INIT -> {
                var original = receiver.upload.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.reservation(), "MULTIPART_INIT", 0, null, null,
                        original.upload().uploadId(), null, null);
            }
            case PART -> {
                var original = receiver.part.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.reservation(), "PART", original.part().number(),
                        original.part().offset(), original.part().length(), original.upload().uploadId(),
                        original.receipt().etag(), null);
            }
            case COMPLETE -> {
                var original = receiver.completion.get();
                assertThat(original).isNotNull();
                requireObservation(db, issued, original.acknowledgement().reservation(), "COMPLETE", 0, null, null,
                        original.upload().uploadId(), null, original.acknowledgement().revision().versionId());
            }
            default -> throw new AssertionError("unexpected single PUT in multipart fixture");
        }
    }

    private static void requireHeld(MetaExactIssuer db, Attempt attempt, StageExactOssFixture http) {
        var owner = db.reader(attempt);
        var status = db.status(attempt, owner);
        assertThat(status.completed()).isFalse();
        assertThat(status.selected()).isFalse();
        assertThat(status.lateKind()).isPositive();
        assertThat(db.role.journal().open(attempt.manifest(), USER, owner)).containsExactly(attempt.request().attempt());
        assertThat(db.role.jobs().owned(attempt.manifest().importId(), owner).terminal()).isEmpty();
        assertThat(http.managedReads()).isZero();
    }

    private static void awaitDeadline(MetaExactIssuer db, Attempt attempt) throws Exception {
        var deadline = Instant.ofEpochMilli(attempt.request().attempt().deadlineEpochMs());
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (db.meta.stageTime(attempt.manifest().importId(), attempt.owner()).isBefore(deadline)) {
            if (System.nanoTime() > limit) throw new AssertionError("Stage deadline was not observed");
            Thread.sleep(50);
        }
    }

    private static void requireObservation(MetaExactIssuer db, IssuedAttempt issued,
            StageExactPublication.Reservation reservation, String kind, int part, Long offset, Long size,
            String upload, String etag, String version) throws Exception {
        var old = issued.attempt();
        var record = db.status(old, db.reader(old));
        assertThat(record.original()).isEqualTo(reservation);
        assertThat(record.original().content()).isEqualTo(old.receipt());
        assertThat(record.task()).isEqualTo(old.request().attempt().taskId());
        assertThat(record.nonce()).isEqualTo(Sha256Digests.sha256Hex(
                java.util.Base64.getUrlDecoder().decode(old.request().ticket().bearer())));
        assertThat(record.latePart()).isEqualTo(part);
        if (kind.equals("PART")) {
            var plan = StageExactMultipartPublication.Plan.of(old.receipt().object().size());
            assertThat(record.lateKind()).isEqualTo(2);
            assertThat(record.lateValue()).isEqualTo(etag);
            assertThat(record.pending()).isTrue();
            assertThat(record.parts()).isEqualTo(part - 1);
            assertThat(record.frozen()).isFalse();
            assertThat(record.uploadId()).isEqualTo(upload);
            assertThat(plan.part(part).offset()).isEqualTo(offset);
            assertThat(plan.part(part).length()).isEqualTo(size);
        } else if (kind.equals("MULTIPART_INIT")) {
            assertThat(record.lateKind()).isOne();
            assertThat(record.lateValue()).isEqualTo(upload);
            assertThat(record.uploadId()).isNull();
            assertThat(record.pending()).isFalse();
            assertThat(record.parts()).isZero();
            assertThat(record.frozen()).isFalse();
        } else {
            assertThat(record.lateKind()).isEqualTo(3);
            assertThat(record.lateValue()).isEqualTo(version);
            assertThat(record.uploadId()).isEqualTo(upload);
            assertThat(record.parts()).isEqualTo(kind.equals("COMPLETE") ? 2 : 0);
            assertThat(record.pending()).isFalse();
            assertThat(record.frozen()).isEqualTo(kind.equals("COMPLETE"));
        }
        var original = db.role.journal().predecessor(old.manifest(), old.request().attempt(), USER, db.reader(old));
        assertThat(original.original().eventId()).isEqualTo(issued.eventId());
        var seal = TaskAdmissionSealRequest.parseFrom(original.original().admissionSeal());
        CanonicalTaskAdmissionSeals.validate(seal, old.request().attempt().taskId());
        assertThat(seal).isEqualTo(issued.seal());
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
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider(); var db = new MetaExactIssuer(directory, http.location("managed"))) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{4, 5});
            var issued = db.start("profile", draft.source(), draft.object(), 120_000, true);
            var selected = StageExactPublication.publish(db.producer(issued.attempt()),
                    provider.accessor(destination.profile()), destination, issued.attempt().receipt(),
                    draft.path(), new Budget());
            assertThat(selected.object()).isEqualTo(draft.object());
            var retained = db.status(issued.attempt());
            assertThat(retained.task()).isEqualTo(issued.attempt().request().attempt().taskId());
            assertThat(retained.predecessors()).isEmpty();
            assertThat(retained.completed()).isTrue();
            assertThat(retained.selected()).isTrue();
            assertThat(retained.lateKind()).isZero();
        }
    }

    @Test
    void drainedSingleAckAndLostSelectionResumeTheOriginalVersionWithoutWritingAgain() throws Exception {
        try (var http = new StageExactOssFixture(directory); var source = http.provider();
                var provider = http.provider(); var db = new MetaExactIssuer(directory, http.location("managed"))) {
            var incoming = http.location("incoming");
            var destination = http.location("managed");
            var managed = provider.accessor(destination.profile());
            var draft = sourceDraft(source.accessor(incoming.profile()), incoming, new byte[]{7, 8, 9});
            var issued = db.start("profile", draft.source(), draft.object(), 120_000, true);
            var old = issued.attempt();
            assertThatThrownBy(() -> StageExactPublication.publish(db.producer(old), managed, destination,
                    old.receipt(), draft.path(), new Budget(Long.MAX_VALUE, true)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("readback stopped");
            var ack = db.status(old);
            assertThat(ack.completed()).isTrue();
            assertThat(ack.selected()).isFalse();
            var writes = http.writes();
            var owner = db.replace(old);
            db.role.journal().drained(old.manifest(), old.request().attempt(),
                    CanonicalTaskAdmissionSeals.closedWithoutOwner(issued.seal()).toByteArray(), USER, owner);
            var first = db.issue(old.manifest(), owner, draft.source(), draft.object(), 120_000, true);
            var recovered = first.attempt();
            var winner = StageExactPublication.publish(db.producer(recovered), managed, destination,
                    recovered.receipt(), draft.path(), new Budget(0, false));
            assertThat(winner.publicationId()).isEqualTo(ack.original().publicationId());
            assertThat(db.status(recovered).nonce()).isNotEqualTo(ack.nonce());
            // Losing the selected response must not issue another PUT or replace the winner.
            db.role.journal().drained(old.manifest(), recovered.request().attempt(),
                    CanonicalTaskAdmissionSeals.closedWithoutOwner(first.seal()).toByteArray(), USER, owner);
            var last = db.issue(old.manifest(), owner, draft.source(), draft.object(), 120_000, true);
            var current = last.attempt();
            var budget = new Budget(0, false);
            var confirmed = StageExactPublication.publish(db.producer(current), managed, destination,
                    current.receipt(), draft.path(), budget);
            assertThat(confirmed).isEqualTo(winner);
            assertThat(budget.read).isEqualTo(draft.object().size());
            assertThat(http.writes()).isEqualTo(writes);
            assertThat(db.status(current).predecessors()).containsExactly(ack.task(), recovered.request().attempt().taskId());
            // This fixture supplies the task terminal bytes. The real journal verifies
            // the task seal, original selection, nonce and immutable version at JOIN.
            var file = PreparedFileSource.newBuilder().setSourceVersionId(draft.source().immutableVersion())
                    .setTenantScope(draft.object().tenantScope()).setContentSha256(draft.object().checksum())
                    .setContentSize(draft.object().size()).setMimeType(current.receipt().mimeType())
                    .setExactManagedPublication(ExactManagedPublicationCodec.encode(
                            confirmed.publicationId(), confirmed.revision()));
            var result = SourcePreparationResult.newBuilder().setAttempt(last.seal().getAttempt())
                    .setRequestSha256(last.seal().getCanonicalRequestChecksum()).setIoJoined(true)
                    .setUsage(ResourceUsage.getDefaultInstance()).setSource(file).build();
            db.role.journal().joined(current.request(), result.toByteArray(), true, USER, owner);
            assertThat(current.store().requireJoinedExactFile(current.request(), USER, owner).revision())
                    .isEqualTo(winner.revision());
            assertThatThrownBy(() -> current.store().requireJoinedExactFile(recovered.request(), USER, owner))
                    .isInstanceOf(AccessDeniedException.class);
        }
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

    private record Draft(Path path, StageImportManifest.Source source, BlobObjectId object) {}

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

}
