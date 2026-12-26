package org.pangrova.metadata.file;

import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.enums.StoredStageSourcePhase;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportJobStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportSourceProgressPostgresTest {
    private static final String BACKEND = "b".repeat(64);
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID PROFILE = UUID.randomUUID();

    @Test
    void sourceOutcomesExposeVerifiedContentAndOnlyAuthoritativeJobTerminalAsPublished() throws Exception {
        var db = MigratedPostgres.create();
        var fence = new JdbcExecutionTransactionFence();
        var anchors = new JdbcExecutionAnchorStore(db);
        var jobs = new JdbcStageImportJobStore(db, fence);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, fence, current);
        UUID id = UUID.randomUUID();
        var destination = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "attachment"),
                "physical", "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(id, "tenant", "alice", STAGE, Instant.EPOCH,
                "profile", PROFILE, 1, destination, BACKEND, StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(List.of("a.png", "b.pdf")));
        jobs.submit(submission, USER);
        var owner = anchors.tryAcquire(submission.executionId(), "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var source = new StageImportManifest.Source("a.png", "version", "etag", 5);
        var other = new StageImportManifest.Source("b.pdf", "version-2", "etag-2", 6);
        jobs.discover(id, source, owner);
        jobs.discover(id, other, owner);
        var manifest = jobs.sealDiscovery(id, owner).manifest().orElseThrow();
        assertThat(observe(jobs, id).phase()).isEqualTo(StoredStageSourcePhase.DISCOVERED);
        store.seal(manifest, USER, owner);
        var request = verificationRequest(store, manifest, owner, "source-outcome");
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), source.sizeBytes()),
                BACKEND, "image/png");
        store.prepare(request, receipt, USER, owner);
        assertThat(observe(jobs, id)).isEqualTo(new StageImportJobStore.SourceObservation(
                0, source.relativePath(), StoredStageSourcePhase.PREPARED, source.sha256(), 5L, null, null, null));

        current.verified = true;
        store.verify(request, new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/"
                + receipt.object().tenantScope() + "/" + "a".repeat(64) + "/" + receipt.object().checksum()),
                USER, owner);
        assertThat(observe(jobs, id)).isEqualTo(new StageImportJobStore.SourceObservation(0, source.relativePath(),
                StoredStageSourcePhase.VERIFIED, source.sha256(), 5L, receipt.object().checksum(), receipt.mimeType(), null));
        current.joined = true;
        store.join(request, new byte[]{1}, true, USER, owner);
        assertThat(observe(jobs, id).phase()).isEqualTo(StoredStageSourcePhase.JOINED);
        var second = jobs.sources(id, "tenant", "alice", 1, 1).orElseThrow();
        assertThat(second.sources()).containsExactly(new StageImportJobStore.SourceObservation(
                1, other.relativePath(), StoredStageSourcePhase.DISCOVERED, other.sha256(), 6L, null, null, null));
        var otherRequest = verificationRequest(store, manifest, owner, "other-outcome", other.sha256());
        var otherReceipt = new StageImportManifest.CopyReceipt(other.sha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "d".repeat(64), other.sizeBytes()),
                BACKEND, "application/pdf");
        store.prepare(otherRequest, otherReceipt, USER, owner);
        store.verify(otherRequest, new StageImportManifest.VerifiedCopy(otherReceipt, "pangrova-blob://v2/"
                + otherReceipt.object().tenantScope() + "/" + "a".repeat(64) + "/" + otherReceipt.object().checksum()),
                USER, owner);
        store.join(otherRequest, new byte[]{2}, true, USER, owner);
        assertThat(jobs.sources(id, "tenant", "alice", 1, 1).orElseThrow().sources().get(0).phase())
                .isEqualTo(StoredStageSourcePhase.JOINED);
        assertThat(store.read(id, manifest.sha256(), USER, owner).joinedSources())
                .containsExactlyInAnyOrder(source.sha256(), other.sha256());
        var binding = new StageImportStore.StageWriteIntent("child-observed", destination.tableId(), "catalog",
                "schema", "table", "attachment", destination.physicalTableId(), destination.catalogIncarnation(),
                1, 0, "b".repeat(64), "c".repeat(64), 2);
        store.bindWrite(id, manifest.sha256(), binding, USER, owner);
        assertThat(jobs.allowChildSubmission(id, owner)).isTrue();
        var publication = new StageImportStore.SnapshotPublication(destination.tableId(), 1, "d".repeat(64),
                manifest.sha256(), "e".repeat(64));
        current.committed = true;
        store.publish(id, manifest.sha256(), publication, USER, owner);
        // Accepted storage may be ahead of public terminal reconciliation; report conservatively.
        assertThat(observe(jobs, id).phase()).isEqualTo(StoredStageSourcePhase.JOINED);
        jobs.finish(id, StageImportTerminal.PUBLISHED, owner);
        assertThat(anchors.yield(owner)).isTrue();
        var finished = jobs.sources(id, "tenant", "alice", 0, 1).orElseThrow();
        assertThat(finished.job().terminal()).contains(StageImportTerminal.PUBLISHED);
        assertThat(finished.sources().get(0)).isEqualTo(new StageImportJobStore.SourceObservation(0,
                source.relativePath(), StoredStageSourcePhase.PUBLISHED, source.sha256(), 5L,
                receipt.object().checksum(), receipt.mimeType(), null));
        assertThat(jobs.sources(id, "tenant", "alice", 1, 1).orElseThrow().sources()).containsExactly(
                new StageImportJobStore.SourceObservation(1, other.relativePath(), StoredStageSourcePhase.PUBLISHED,
                        other.sha256(), 6L, otherReceipt.object().checksum(), otherReceipt.mimeType(), null));
    }

    @Test
    void divergentPhysicalManifestCannotProceedBeyondOriginalPublicSelection() throws Exception {
        var db = MigratedPostgres.create();
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        var store = new JdbcStageImportStore(db, fence, new CurrentAuthority());
        var destination = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "attachment"), "physical",
                "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, destination, BACKEND, StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(List.of("a")));
        var id = submission.importId();
        jobs.submit(submission, USER);
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(submission.executionId(), "owner",
                "incarnation", Duration.ofMinutes(2)).orElseThrow();
        var source = new StageImportManifest.Source("a", "original", "", 1);
        jobs.discover(id, source, owner);
        var manifest = jobs.sealDiscovery(id, owner).manifest().orElseThrow();
        // The original selection now rejects a conflicting physical seal before any durable admission.
        var different = submission.manifest(manifest.discoveredAt(),
                List.of(new StageImportManifest.Source("a", "other", "", 1)));
        assertThatThrownBy(() -> store.seal(different, USER, owner))
                .isInstanceOf(FileStorageException.class)
                .hasStackTraceContaining("Stage public manifest lacks its sealed source selection");
        var observed = jobs.sources(id, "tenant", "alice", 0, 1).orElseThrow();
        assertThat(observed.job().manifest()).contains(manifest);
        assertThat(observed.sources()).containsExactly(new StageImportJobStore.SourceObservation(
                0, source.relativePath(), StoredStageSourcePhase.DISCOVERED, source.sha256(), source.sizeBytes(), null, null, null));
        // The rejected transaction did not prevent the exact legitimate original seal.
        assertThat(store.seal(manifest, USER, owner).manifest()).isEqualTo(manifest);
        assertThat(jobs.sources(id, "tenant", "alice", 0, 1).orElseThrow().sources())
                .containsExactlyElementsOf(observed.sources());
    }

    private static StageImportJobStore.SourceObservation observe(JdbcStageImportJobStore jobs, UUID id) {
        return jobs.sources(id, "tenant", "alice", 0, 1).orElseThrow().sources().get(0);
    }

    private static StageImportAccess.Request verificationRequest(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner, String task) {
        return verificationRequest(store, manifest, owner, task, manifest.sources().get(0).sha256());
    }

    private static StageImportAccess.Request verificationRequest(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner, String task, String source) {
        var attempt = new StageImportAccess.Attempt(owner.executionId(), task, "worker", "worker-domain", "worker-i",
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1, System.currentTimeMillis() + 60_000,
                "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source, attempt,
                store.issue(manifest.importId(), manifest.sha256(), source, attempt, USER, owner));
        store.redeem(request, USER, owner);
        return request;
    }

    /** Fixture evidence port; verifies repository observations, not a real Native child publication. */
    private static final class CurrentAuthority implements StageImportTransactionAuthority {
        private boolean verified;
        private boolean joined;
        private boolean committed;

        @Override public void requireCurrent(Connection c, StageImportManifest m, UserIdentity actor) {
            if (!USER.equals(actor) || !m.tenantId().equals("tenant")) throw new AccessDeniedException("fixture");
        }
        @Override public StageImportAccess.PredecessorIssuance predecessorIssuance(Connection connection,
                StageImportManifest manifest, StageImportAccess.Attempt predecessor) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Fixture does not own original Stage predecessor issuance");
        }
        @Override public void requireAttempt(Connection c, StageImportManifest m, StageImportAccess.Attempt a) {}
        @Override public void requireVerified(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                StageImportManifest.VerifiedCopy receipt) {
            if (!verified) throw new IllegalStateException("no fixture readback proof");
        }
        @Override public java.util.Optional<StageImportAccess.JoinedExactPublication> requireJoined(
                Connection c, StageImportManifest m, StageImportAccess.Attempt a, String sourceSha256,
                byte[] result, boolean succeeded) {
            if (!joined || !succeeded) throw new IllegalStateException("no fixture joined result");
            return java.util.Optional.empty();
        }
        @Override public void requirePredecessorDrained(Connection c, StageImportManifest m,
                StageImportAccess.Attempt a, byte[] drain) {
            throw new AssertionError("Unexpected predecessor drain");
        }
        @Override public void requireBinding(Connection c, StageImportStore.State state,
                StageImportStore.StageWriteIntent binding, UserIdentity actor) {}
        @Override public void requireCommitted(Connection c, StageImportStore.State state,
                StageImportStore.SnapshotPublication publication, UserIdentity actor) {
            if (!committed) throw new IllegalStateException("no fixture accepted snapshot");
        }
        @Override public void requireAborted(Connection c, StageImportStore.State state, UserIdentity actor) {
            throw new AssertionError("Unexpected abort");
        }
    }
}
