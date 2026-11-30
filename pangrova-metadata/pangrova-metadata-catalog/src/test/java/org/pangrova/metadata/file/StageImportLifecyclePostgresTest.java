package org.pangrova.metadata.file;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.postgresql.importing.JdbcStageImportStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportLifecyclePostgresTest {
    private static final String BACKEND = "b".repeat(64);
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"),
            Instant.EPOCH);
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID PROFILE = UUID.randomUUID();

    @Test
    void exactManifestCopyJoinAndAcceptedSnapshotRetainEvidenceThroughRealPostgres() throws Exception {
        DataSource db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var firstAnchor = anchors.tryAcquire("stage-first", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var first = manifest(firstAnchor, "first.png");
        var binding = prepare(store, first, firstAnchor, current, 0L, "child-one", "c".repeat(64));
        assertThat(count(db, "query_evidence_retention")).isEqualTo(1);
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO query_state_journal(event_id,query_id,state,timestamp_ms) VALUES(?,?,'FINISHED',1)
                """)) {
            insert.setObject(1, UUID.randomUUID());
            insert.setString(2, binding.childExecutionId());
            insert.executeUpdate();
        }
        assertThatThrownBy(() -> {
            try (var connection = db.getConnection(); var statement = connection.createStatement()) {
                statement.executeUpdate("DELETE FROM query_state_journal WHERE query_id='child-one'");
            }
        }).isInstanceOf(java.sql.SQLException.class);
        var publication = new StageImportStore.SnapshotPublication("table-uuid", 1, "d".repeat(64),
                first.sha256(), "e".repeat(64));
        assertThatThrownBy(() -> store.publish(first.importId(), first.sha256(), publication, USER, firstAnchor))
                .hasMessageContaining("no accepted source");
        assertThat(count(db, "stage_import_snapshot_blob_roots")).isZero();
        current.committed = true;
        assertThat(store.publish(first.importId(), first.sha256(), publication, USER, firstAnchor).published())
                .contains(publication);
        assertThat(count(db, "query_evidence_retention")).isZero();
        assertThat(count(db, "stage_import_snapshot_blob_roots")).isEqualTo(1);
        assertThat(store.publish(first.importId(), first.sha256(), publication, USER, firstAnchor).published())
                .contains(publication);

        var secondAnchor = anchors.tryAcquire("stage-second", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var second = manifest(secondAnchor, "second.png");
        prepare(store, second, secondAnchor, current, 1, "child-two", "f".repeat(64));
        var secondPublication = new StageImportStore.SnapshotPublication("table-uuid", 2, "1".repeat(64),
                second.sha256(), "2".repeat(64));
        store.publish(second.importId(), second.sha256(), secondPublication, USER, secondAnchor);
        assertThat(count(db, "stage_import_snapshot_blob_roots")).isEqualTo(3);
        current.allowed = false;
        assertThatThrownBy(() -> store.read(second.importId(), second.sha256(), USER, secondAnchor))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void uncertainSourceAttemptRequiresRealDrainBeforeSameOwnerCanRetry() throws Exception {
        DataSource db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var owner = anchors.tryAcquire("stage-recovery", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var manifest = manifest(owner, "source.pdf");
        store.seal(manifest, USER, owner);
        var source = manifest.sources().get(0);
        var first = new StageImportAccess.Attempt(owner.executionId(), "task-one", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "a".repeat(64));
        var second = new StageImportAccess.Attempt(owner.executionId(), "task-two", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "a".repeat(64));
        var ticket = store.issue(manifest.importId(), manifest.sha256(), source.sha256(), first, USER, owner);
        assertThat(store.openAttempts(manifest.importId(), manifest.sha256(), USER, owner)).containsExactly(first);
        assertThatThrownBy(() -> store.issue(manifest.importId(), manifest.sha256(), source.sha256(),
                second, USER, owner)).isInstanceOf(org.pangrova.file.api.exception.FileStorageException.class);
        assertThatThrownBy(() -> store.closePredecessor(manifest.importId(), manifest.sha256(), first,
                new byte[]{1}, USER, owner)).hasMessageContaining("no predecessor drain proof");
        current.joined = true;
        store.closePredecessor(manifest.importId(), manifest.sha256(), first, new byte[]{1}, USER, owner);
        assertThat(store.openAttempts(manifest.importId(), manifest.sha256(), USER, owner)).isEmpty();
        assertThatThrownBy(() -> store.redeem(new StageImportAccess.Request(manifest.importId(),
                manifest.sha256(), source.sha256(), first, ticket), USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        store.issue(manifest.importId(), manifest.sha256(), source.sha256(), second, USER, owner);
        assertThat(store.openAttempts(manifest.importId(), manifest.sha256(), USER, owner)).containsExactly(second);
        assertThatThrownBy(() -> store.closePredecessor(manifest.importId(), manifest.sha256(), first,
                new byte[]{2}, USER, owner)).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void incompleteMultipartBlocksPublicationAndCancellationUntilExactDrainedOwnerCleanup() throws Exception {
        DataSource db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var owner = anchors.tryAcquire("stage-multipart", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var manifest = manifest(owner, "source.pdf");
        store.seal(manifest, USER, owner);
        var source = manifest.sources().get(0);
        var first = new StageImportAccess.Attempt(owner.executionId(), "task-one", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "a".repeat(64));
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(), first,
                store.issue(manifest.importId(), manifest.sha256(), source.sha256(), first, USER, owner));
        store.redeem(request, USER, owner);
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "application/pdf");
        store.prepare(request, receipt, USER, owner);
        var handle = new ManagedBlobStorage.MultipartHandle(object, BACKEND, "provider-upload-id");
        store.openMultipart(request, handle, USER, owner);
        store.openMultipart(request, handle, USER, owner);
        assertThat(store.pendingMultipart(manifest.importId(), manifest.sha256(), USER, owner))
                .containsExactly(new StageImportStore.PendingMultipart(source.sha256(), handle));
        current.verified = true;
        var verified = new StageImportManifest.VerifiedCopy(receipt,
                "pangrova-blob://v2/" + object.tenantScope() + "/" + "a".repeat(64) + "/" + object.checksum());
        assertThatThrownBy(() -> store.verify(request, verified, USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        current.joined = true;
        store.closePredecessor(manifest.importId(), manifest.sha256(), first, new byte[]{1}, USER, owner);
        assertThatThrownBy(() -> store.abort(manifest.importId(), manifest.sha256(), USER, owner))
                .hasMessageContaining("multipart transfer remains unresolved");
        var second = new StageImportAccess.Attempt(owner.executionId(), "task-two", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "b".repeat(64), true);
        var cleanup = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(), second,
                store.issue(manifest.importId(), manifest.sha256(), source.sha256(), second, USER, owner));
        store.redeem(cleanup, USER, owner);
        assertThatThrownBy(() -> store.prepare(cleanup, receipt, USER, owner)).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> store.resolveMultipart(cleanup, new ManagedBlobStorage.MultipartResolution(
                handle, ManagedBlobStorage.MultipartDisposition.OWN_COMPLETED, "fake-version"), USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        var closed = new ManagedBlobStorage.MultipartResolution(handle, ManagedBlobStorage.MultipartDisposition.ABORTED,
                null);
        store.resolveMultipart(cleanup, closed, USER, owner);
        store.resolveMultipart(cleanup, closed, USER, owner);
        store.join(cleanup, new byte[]{2}, false, USER, owner);
        assertThat(store.pendingMultipart(manifest.importId(), manifest.sha256(), USER, owner)).isEmpty();
        assertThat(store.abort(manifest.importId(), manifest.sha256(), USER, owner).aborted()).isTrue();
        assertThatThrownBy(() -> {
            try (var connection = db.getConnection(); var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE managed_blob_multipart_transfers SET disposition='EXISTING' "
                        + "WHERE provider_upload_id='provider-upload-id'");
            }
        }).isInstanceOf(java.sql.SQLException.class);
    }

    @Test
    void terminalChildConflictCodeSurvivesQueryEvidenceRelease() throws Exception {
        DataSource db = MigratedPostgres.create();
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var owner = anchors.tryAcquire("stage-write-conflict", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var manifest = manifest(owner, "x.pdf");
        var binding = prepare(store, manifest, owner, current, 7, "child-conflict", "f".repeat(64));
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO query_state_journal(event_id,query_id,state,timestamp_ms,terminal_outcome)
                VALUES(?,?,'FAILED',1,?::jsonb)
                """)) {
            insert.setObject(1, UUID.randomUUID());
            insert.setString(2, binding.childExecutionId());
            insert.setString(3, "{\"resultDisposition\":\"NONE\",\"error\":{\"errorCode\":\"DML-0002\"}}");
            insert.executeUpdate();
        }
        assertThat(store.abort(manifest.importId(), manifest.sha256(), USER, owner).aborted()).isTrue();
        assertThat(count(db, "query_evidence_retention")).isZero();
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM query_state_journal WHERE query_id='child-conflict'");
            try (var rows = statement.executeQuery("SELECT abort_code FROM stage_import_manifests")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("DML-0002");
            }
        }
    }

    private static StageImportStore.StageWriteIntent prepare(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor anchor, CurrentAuthority current, long base, String child, String content) {
        assertThat(store.seal(manifest, USER, anchor).manifest()).isEqualTo(manifest);
        var source = manifest.sources().get(0);
        var attempt = new StageImportAccess.Attempt(anchor.executionId(), "task-" + child, "worker", "worker-domain",
                "worker-i", anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), 1,
                System.currentTimeMillis()+60_000, "a".repeat(64));
        var ticket = store.issue(manifest.importId(), manifest.sha256(), source.sha256(), attempt, USER, anchor);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(),
                attempt, ticket);
        assertThat(store.redeem(request, USER, anchor).source()).isEqualTo(source);
        assertThatThrownBy(() -> store.redeem(request, USER, anchor)).isInstanceOf(AccessDeniedException.class);
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), content, source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "image/png");
        assertThat(store.prepare(request, receipt, USER, anchor)).isEqualTo(receipt);
        current.verified = false;
        var verified = new StageImportManifest.VerifiedCopy(receipt,
                "pangrova-blob://v2/" + object.tenantScope() + "/" + "a".repeat(64) + "/" + content);
        assertThatThrownBy(() -> store.verify(request, verified, USER, anchor)).hasMessageContaining("no readback");
        current.verified = true;
        store.verify(request, verified, USER, anchor);
        current.joined = false;
        assertThatThrownBy(() -> store.join(request, new byte[]{1}, true, USER, anchor))
                .hasMessageContaining("no joined worker");
        current.joined = true;
        store.join(request, new byte[]{1}, true, USER, anchor);
        var binding = new StageImportStore.StageWriteIntent(child, "table-uuid", "catalog", "schema", "table",
                "attachment",
                "physical", "catalog-incarnation", 1, base, "b".repeat(64), "c".repeat(64), 1);
        assertThat(store.bindWrite(manifest.importId(), manifest.sha256(), binding, USER, anchor).writeBinding())
                .contains(binding);
        return binding;
    }

    private static StageImportManifest manifest(ExecutionAnchor anchor, String path) {
        return new StageImportManifest(UUID.randomUUID(), "tenant", "alice", anchor.executionId(), STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, "table-uuid", BACKEND, Instant.EPOCH,
                List.of(new StageImportManifest.Source(path, "version", "opaque-etag", 5)));
    }

    private static long count(DataSource db, String table) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    /** Separate fixture authority, not a production source/commit provider. */
    private static final class CurrentAuthority implements JdbcStageImportStore.CurrentAuthority {
        private boolean allowed = true;
        private boolean verified;
        private boolean joined;
        private boolean committed;
        @Override public void requireCurrent(Connection c, StageImportManifest m, UserIdentity u) {
            if (!allowed) throw new AccessDeniedException("revoked Stage access");
        }
        @Override public void requireAttempt(Connection c, StageImportManifest m, StageImportAccess.Attempt a) { }
        @Override public void requireVerified(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                StageImportManifest.VerifiedCopy r) {
            if (!verified) throw new IllegalStateException("no readback proof");
        }
        @Override public void requireJoined(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                byte[] result, boolean succeeded) {
            if (!joined) throw new IllegalStateException("no joined worker proof");
        }
        @Override public void requirePredecessorDrained(Connection c, StageImportManifest m,
                StageImportAccess.Attempt a, byte[] drain) {
            if (!joined) throw new IllegalStateException("no predecessor drain proof");
        }
        @Override public void requireBinding(Connection c, StageImportStore.State state,
                StageImportStore.StageWriteIntent b, UserIdentity u) { }
        @Override public void requireCommitted(Connection c, StageImportStore.State state,
                StageImportStore.SnapshotPublication p, UserIdentity u) {
            if (!committed) throw new IllegalStateException("no accepted source proof");
        }
        @Override public void requireAborted(Connection c, StageImportStore.State state, UserIdentity u) { }
    }
}
