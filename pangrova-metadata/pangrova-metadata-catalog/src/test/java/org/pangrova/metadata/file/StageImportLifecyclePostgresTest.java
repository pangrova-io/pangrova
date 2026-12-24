package org.pangrova.metadata.file;

import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.filesystem.api.blob.enums.ManagedMultipartDisposition;
import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.persistence.file.api.importing.StageImportTransactionAuthority;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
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

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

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
    void boundedOriginalSourcePagesSealAndReplayWithoutRelaxingTheirTenantOrRoster() throws Exception {
        verifyBoundedSourceReplay(MigratedPostgres.create());
    }

    static void verifyBoundedSourceReplay(DataSource db) throws Exception {
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquire("stage-paged-roster", "owner", "incarnation",
                Duration.ofMinutes(5)).orElseThrow();
        var authority = new CurrentAuthority();
        var first = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), authority);
        var original = java.util.stream.IntStream.range(0, StageImportManifest.MAX_SOURCES)
                .mapToObj(index -> new StageImportManifest.Source("shard/sample-%05d.parquet".formatted(index),
                        "v-" + index, index % 2 == 0 ? "" : "opaque-etag", (long) index + (1L << 32))).toList();
        var importId = UUID.randomUUID();
        var identity = pagedManifest(anchor, importId, original);
        assertThat(first.seal(identity, USER, anchor).manifest()).isEqualTo(identity);
        // A fresh store observes a lost response as the same exact admission, not another manifest or copy.
        var reopened = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), authority);
        var reversed = new java.util.ArrayList<>(original);
        java.util.Collections.reverse(reversed);
        assertThat(reopened.seal(pagedManifest(anchor, importId, reversed), USER, anchor).manifest())
                .isEqualTo(identity);
        assertThat(count(db, "stage_import_manifests")).isOne();
        assertThat(count(db, "stage_import_manifest_sources")).isEqualTo(StageImportManifest.MAX_SOURCES);

        var tampered = new java.util.ArrayList<>(original);
        var last = tampered.get(tampered.size() - 1);
        tampered.set(tampered.size() - 1, new StageImportManifest.Source(last.relativePath(), "different",
                last.etag(), last.sizeBytes()));
        assertThatThrownBy(() -> reopened.seal(pagedManifest(anchor, importId, tampered), USER, anchor))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(count(db, "stage_import_manifest_sources")).isEqualTo(StageImportManifest.MAX_SOURCES);

        // Deliberately inconsistent privileged fixture: one root cannot adopt a foreign source row.
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO stage_import_manifest_sources
                    (import_id,source_sha256,relative_path,immutable_version,etag,size_bytes)
                VALUES(?,?,'fixture-unowned','v1','',1)
                """)) {
            insert.setObject(1, importId);
            // This sorts after all original lower-case digests: crossing the final full page must fail too.
            insert.setString(2, "f".repeat(64));
            insert.executeUpdate();
        }
        assertThatThrownBy(() -> reopened.seal(identity, USER, anchor))
                .hasMessageContaining("differs from its original exact source roster");
        authority.allowed = false;
        assertThatThrownBy(() -> reopened.seal(identity, USER, anchor)).isInstanceOf(AccessDeniedException.class);
    }

    private static StageImportManifest pagedManifest(ExecutionAnchor anchor, UUID id,
            List<StageImportManifest.Source> sources) {
        return new StageImportManifest(id, "tenant", "alice", anchor.executionId(), STAGE, Instant.EPOCH, "profile",
                PROFILE, 1, "table-uuid", BACKEND, StagePublicationMode.GOVERNED_CONTENT, Instant.EPOCH, sources);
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
                System.currentTimeMillis() + 60_000, "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
        var second = new StageImportAccess.Attempt(owner.executionId(), "task-two", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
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
        verifyMultipartHold(MigratedPostgres.create(), () -> {});
    }

    static void verifyMultipartHold(DataSource db, Runnable upgrade) throws Exception {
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
                System.currentTimeMillis() + 60_000, "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(), first,
                store.issue(manifest.importId(), manifest.sha256(), source.sha256(), first, USER, owner));
        store.redeem(request, USER, owner);
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "application/pdf");
        store.prepare(request, receipt, USER, owner);
        var handle = new ManagedBlobStorage.MultipartHandle(object, BACKEND, "provider-upload-id");
        store.openMultipart(request, handle, USER, owner);
        store.openMultipart(request, handle, USER, owner);
        upgrade.run();
        requireRetained(db, "TRUNCATE managed_blob_multipart_transfers");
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
                System.currentTimeMillis() + 60_000, "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, true);
        var cleanup = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(), second,
                store.issue(manifest.importId(), manifest.sha256(), source.sha256(), second, USER, owner));
        store.redeem(cleanup, USER, owner);
        assertThatThrownBy(() -> store.prepare(cleanup, receipt, USER, owner)).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> store.resolveMultipart(cleanup, new ManagedBlobStorage.MultipartResolution(
                handle, ManagedMultipartDisposition.OWN_COMPLETED, "fake-version"), USER, owner))
                .isInstanceOf(AccessDeniedException.class);
        var closed = new ManagedBlobStorage.MultipartResolution(handle, ManagedMultipartDisposition.ABORTED,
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
    void abortedUnboundPublicImportRetiresOnlyItsOwnRootAfterExactAttemptAndMultipartClosure() throws Exception {
        var db = MigratedPostgres.create();
        var fixture = openUnboundCopy(db);
        var manifest = fixture.manifest();
        var store = fixture.store();
        var owner = fixture.owner();
        var request = fixture.request();
        var handle = new ManagedBlobStorage.MultipartHandle(fixture.receipt().object(), BACKEND, "fixture-upload");
        store.openMultipart(request, handle, USER, owner);
        fixture.jobs().cancel(manifest.importId(), manifest.tenantId(), USER);
        assertThatThrownBy(() -> store.abort(manifest.importId(), manifest.sha256(), USER, owner))
                .hasMessageContaining("attempt drain");
        fixture.current().joined = true;
        store.closePredecessor(manifest.importId(), manifest.sha256(), request.attempt(), new byte[]{1}, USER, owner);
        assertThatThrownBy(() -> store.abort(manifest.importId(), manifest.sha256(), USER, owner))
                .hasMessageContaining("multipart transfer remains unresolved");
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();

        var cleanup = new StageImportAccess.Attempt(owner.executionId(), "cleanup", "worker", "worker-domain",
                "worker-i", owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, true);
        var cleanupRequest = new StageImportAccess.Request(manifest.importId(), manifest.sha256(),
                request.sourceSha256(), cleanup,
                store.issue(manifest.importId(), manifest.sha256(), request.sourceSha256(), cleanup, USER, owner));
        store.redeem(cleanupRequest, USER, owner);
        // Storage-provider qualification is separate; this fixture exercises the actual durable receipt lifecycle.
        store.resolveMultipart(cleanupRequest, new ManagedBlobStorage.MultipartResolution(
                handle, ManagedMultipartDisposition.ABORTED, null), USER, owner);
        assertThatThrownBy(() -> store.abort(manifest.importId(), manifest.sha256(), USER, owner))
                .hasMessageContaining("attempt drain");
        store.join(cleanupRequest, new byte[]{2}, false, USER, owner);
        assertThat(store.abort(manifest.importId(), manifest.sha256(), USER, owner).aborted()).isTrue();
        assertThat(store.abort(manifest.importId(), manifest.sha256(), USER, owner).aborted()).isTrue();
        assertStageRootRetirement(db, fixture, 2, 1);
        assertThat(fixture.jobs().allowChildSubmission(manifest.importId(), owner)).isFalse();
        fixture.jobs().finish(manifest.importId(), StageImportTerminal.ABORTED, owner);
        assertThat(new JdbcExecutionAnchorStore(db).yield(owner)).isTrue();
        assertStageRootRetirement(db, fixture, 2, 1);
    }

    @Test
    void abortWithoutUnstartedPublicCancellationOrWithAChildIntentDoesNotRetireCopyRoots() throws Exception {
        var db = MigratedPostgres.create();
        var withoutCancel = openUnboundCopy(db);
        joinUnboundCopy(withoutCancel);
        var manifest = withoutCancel.manifest();
        assertThat(withoutCancel.store().abort(manifest.importId(), manifest.sha256(), USER,
                withoutCancel.owner()).aborted()).isTrue();
        withoutCancel.jobs().cancel(manifest.importId(), manifest.tenantId(), USER);
        withoutCancel.store().abort(manifest.importId(), manifest.sha256(), USER, withoutCancel.owner());
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();

        var bound = openUnboundCopy(db);
        joinUnboundCopy(bound);
        var child = new StageImportStore.StageWriteIntent(StageImportRows.childExecutionId(bound.manifest().importId()),
                bound.manifest().destinationTableId(), "catalog", "schema", "table", "attachment",
                "physical", "catalog-incarnation", 1, 0, "b".repeat(64), "c".repeat(64), 1);
        bound.store().bindWrite(bound.manifest().importId(), bound.manifest().sha256(), child, USER, bound.owner());
        bound.jobs().cancel(bound.manifest().importId(), bound.manifest().tenantId(), USER);
        assertThat(bound.jobs().allowChildSubmission(bound.manifest().importId(), bound.owner())).isFalse();
        bound.store().abort(bound.manifest().importId(), bound.manifest().sha256(), USER, bound.owner());
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(2);
    }

    @Test
    void stageRootRetirementUpgradeDoesNotPromoteHistoricalAbortedOrPreparedImports() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        var inventory = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        var retirement = MigrationVersion.fromVersion("197");
        var predecessor = Arrays.stream(inventory.info().all()).map(info -> info.getVersion())
                .filter(version -> version != null && version.compareTo(retirement) < 0)
                .max(MigrationVersion::compareTo).orElseThrow();
        Flyway.configure().dataSource(db).locations("classpath:db/migration")
                .target(predecessor.getVersion()).load().migrate();
        var aborted = openUnboundCopy(db, true);
        joinUnboundCopy(aborted);
        abortPublicCopy(aborted);
        var stillOpen = openUnboundCopy(db, true);
        joinUnboundCopy(stillOpen);
        var migration = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                .target("197").load();
        assertThat(migration.migrate().migrationsExecuted).isOne();
        assertThat(migration.info().current().getVersion()).isEqualTo(retirement);
        migration.validate();
        assertThat(migration.migrate().migrationsExecuted).isZero();
        assertDeterministicStageChildIds(db);
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        abortPublicCopy(stillOpen);
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(2);

        var fresh = openUnboundCopy(db, true);
        joinUnboundCopy(fresh);
        abortPublicCopy(fresh);
        assertStageRootRetirement(db, fresh, 1, 0);
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(3);
    }

    private static void assertDeterministicStageChildIds(DataSource db) throws Exception {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT stage_import_retirement_child_id(?)")) {
            for (int i = 0; i < 32; i++) {
                var id = new UUID(0, i);
                query.setObject(1, id);
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo(StageImportRows.childExecutionId(id));
                }
            }
        }
    }

    private static void abortPublicCopy(UnboundCopy fixture) {
        var manifest = fixture.manifest();
        fixture.jobs().cancel(manifest.importId(), manifest.tenantId(), USER);
        assertThat(fixture.store().abort(manifest.importId(), manifest.sha256(), USER, fixture.owner()).aborted())
                .isTrue();
        fixture.jobs().finish(manifest.importId(), StageImportTerminal.ABORTED, fixture.owner());
    }

    private static void assertStageRootRetirement(DataSource db, UnboundCopy fixture, long attempts, long transfers)
            throws Exception {
        assertThat(count(db, "stage_import_copy_root_retirements")).isEqualTo(1);
        assertThat(count(db, "stage_import_retired_copy_roots")).isEqualTo(1);
        var manifest = fixture.manifest();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT tenant_id,manifest_sha256,execution_id,child_execution_id,owner_id,owner_incarnation,
                    owner_fencing_token,prepared_roots,closed_attempts,resolved_transfers
                FROM stage_import_copy_root_retirements WHERE import_id=?
                """)) {
            query.setObject(1, manifest.importId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(manifest.tenantId());
                assertThat(rows.getString(2)).isEqualTo(manifest.sha256());
                assertThat(rows.getString(3)).isEqualTo(manifest.executionId());
                assertThat(rows.getString(4)).isEqualTo(StageImportRows.childExecutionId(manifest.importId()));
                assertThat(rows.getString(5)).isEqualTo(fixture.owner().ownerId());
                assertThat(rows.getString(6)).isEqualTo(fixture.owner().ownerIncarnation());
                assertThat(rows.getLong(7)).isEqualTo(fixture.owner().fencingToken());
                assertThat(rows.getLong(8)).isEqualTo(1);
                assertThat(rows.getLong(9)).isEqualTo(attempts);
                assertThat(rows.getLong(10)).isEqualTo(transfers);
            }
        }
        try (var connection = db.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT legacy_unknown,physical_gc_enabled "
                     + "FROM managed_file_reachability_policy")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
            assertThat(rows.getBoolean(2)).isFalse();
        }
        assertThat(count(db, "managed_file_reference_roots")).isGreaterThanOrEqualTo(1);
        requireRetained(db, "TRUNCATE stage_import_copy_root_retirements");
    }

    private static UnboundCopy openUnboundCopy(DataSource db) throws Exception {
        return openUnboundCopy(db, false);
    }

    private static UnboundCopy openUnboundCopy(DataSource db, boolean beforeDiscoveryRejections) throws Exception {
        var fence = new JdbcExecutionTransactionFence();
        var jobs = new JdbcStageImportJobStore(db, fence);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, fence, current);
        var destination = new StageImportJobStore.Destination("table-uuid",
                new StageImportRows.Target("catalog", "schema", "table", "attachment"),
                "physical", "catalog-incarnation", 1, 0);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, destination, BACKEND, StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(List.of("file.pdf")));
        var id = submission.importId();
        if (beforeDiscoveryRejections) {
            // Only the V196/V197 historical migration fixture uses the original
            // pre-V207 job insertion; current admission requires its rejection ledger.
            seedHistoricalJob(db, submission);
            assertThat(jobs.find(id, submission.tenantId(), submission.principal()).orElseThrow().submission())
                    .isEqualTo(submission);
        } else {
            jobs.submit(submission, USER);
        }
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(submission.executionId(), "owner", "incarnation",
                Duration.ofMinutes(5)).orElseThrow();
        var source = new StageImportManifest.Source("file.pdf", "version", "opaque-etag", 5);
        jobs.discover(id, source, owner);
        var manifest = jobs.sealDiscovery(id, owner).manifest().orElseThrow();
        store.seal(manifest, USER, owner);
        var request = verificationRequest(store, manifest, owner, "prepare");
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "application/pdf");
        store.prepare(request, receipt, USER, owner);
        return new UnboundCopy(jobs, store, current, manifest, owner, request, receipt);
    }

    private static void seedHistoricalJob(DataSource db, StageImportJobStore.Submission submission) throws Exception {
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO stage_import_jobs(import_id,tenant_id,principal,execution_id,submission_json)
                VALUES(?,?,?,?,?::jsonb)
                """)) {
            insert.setObject(1, submission.importId());
            insert.setString(2, submission.tenantId());
            insert.setString(3, submission.principal());
            insert.setString(4, submission.executionId());
            insert.setString(5, JsonMapperFactory.create().writeValueAsString(submission));
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static void joinUnboundCopy(UnboundCopy fixture) {
        var receipt = fixture.receipt();
        var object = receipt.object();
        fixture.current().verified = true;
        fixture.store().verify(fixture.request(), new StageImportManifest.VerifiedCopy(receipt,
                "pangrova-blob://v2/" + object.tenantScope() + "/" + "a".repeat(64) + "/" + object.checksum()),
                USER, fixture.owner());
        fixture.current().joined = true;
        fixture.store().join(fixture.request(), new byte[]{1}, true, USER, fixture.owner());
    }

    /** Uses the same existing explicit test authority ports, not a fabricated production provider. */
    private record UnboundCopy(JdbcStageImportJobStore jobs, JdbcStageImportStore store, CurrentAuthority current,
                               StageImportManifest manifest, ExecutionAnchor owner, StageImportAccess.Request request,
                               StageImportManifest.CopyReceipt receipt) { }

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

    @Test
    void positiveFileEvidenceSurvivesLegalVerifierHandoffAndTerminalPublication() throws Exception {
        verifyPositiveFileEvidence(MigratedPostgres.create(), () -> {});
    }

    @Test
    void upgradePreservesPreparedAndVerifiedHistoryWithoutFabricatingClosure() throws Exception {
        var db = previousSchema();
        verifyPositiveFileEvidence(db, () -> upgradeSchema(db));
    }

    @Test
    void upgradePreservesUnresolvedMultipartUntilTheExactRecoveryReceipt() throws Exception {
        var db = previousSchema();
        verifyMultipartHold(db, () -> upgradeSchema(db));
    }

    @Test
    void canonicalEmptyReceiptRemainsReadableButNoncanonicalHistoricalContentStaysHeld() throws Exception {
        var db = previousSchema();
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var validOwner = anchors.tryAcquire("stage-empty-valid", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var valid = emptyManifest(validOwner);
        store.seal(valid, USER, validOwner);
        var validRequest = verificationRequest(store, valid, validOwner, "task-valid");
        String empty = Sha256Digests.sha256Hex(new byte[0]);
        var receipt = new StageImportManifest.CopyReceipt(validRequest.sourceSha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), empty, 0), BACKEND, "text/plain");
        store.prepare(validRequest, receipt, USER, validOwner);

        var oldOwner = anchors.tryAcquire("stage-empty-history", "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        var old = emptyManifest(oldOwner);
        store.seal(old, USER, oldOwner);
        var oldRequest = verificationRequest(store, old, oldOwner, "task-history");
        // Isolated pre-upgrade historical fixture: an invalid content digest is retained but never repaired.
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO stage_import_copy_receipts
                    (import_id,tenant_id,source_sha256,blob_tenant_scope,content_sha256,content_bytes,
                     mime_type,backend_sha256,prepared_nonce_sha256)
                SELECT import_id,'tenant',source_sha256,?, ?,0,'text/plain',?,nonce_sha256
                FROM stage_import_copy_admissions WHERE import_id=? AND source_sha256=?
                """)) {
            insert.setString(1, Sha256Digests.sha256Hex("tenant"));
            insert.setString(2, "a".repeat(64));
            insert.setString(3, BACKEND);
            insert.setObject(4, old.importId());
            insert.setString(5, oldRequest.sourceSha256());
            assertThat(insert.executeUpdate()).isOne();
        }
        upgradeSchema(db);
        assertThat(store.read(valid.importId(), valid.sha256(), USER, validOwner).prepared()).containsExactly(receipt);
        assertThatThrownBy(() -> store.read(old.importId(), old.sha256(), USER, oldOwner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Stage copy evidence lineage")
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(count(db, "stage_import_copy_root_retirements")).isZero();
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(2);
    }

    private static StageImportManifest emptyManifest(ExecutionAnchor owner) {
        return new StageImportManifest(UUID.randomUUID(), "tenant", "alice", owner.executionId(), STAGE,
                Instant.EPOCH, "profile", PROFILE, 1, "table-uuid", BACKEND, StagePublicationMode.GOVERNED_CONTENT, Instant.EPOCH,
                List.of(new StageImportManifest.Source("empty.txt", "version", "opaque-etag", 0)));
    }

    @Test
    void legacyJoinedReceiptWithoutSuccessfulClosedAttemptIsNotReadableAfterUpgrade() throws Exception {
        var db = previousSchema();
        var fixture = openLegacyCopy(db);
        // Only seed an incomplete historical record in the isolated pre-V187 test schema.
        // No actual provider or Native result is asserted by this fixture.
        try (var c = db.getConnection(); var s = c.prepareStatement("""
                UPDATE stage_import_copy_receipts SET joined_nonce_sha256=verified_nonce_sha256,joined_result_sha256=?
                WHERE import_id=?
                """)) {
            s.setString(1, Sha256Digests.sha256Hex(new byte[]{7}));
            s.setObject(2, fixture.manifest().importId());
            assertThat(s.executeUpdate()).isEqualTo(1);
        }
        upgradeSchema(db);
        requireUnresolvedLegacyCopy(fixture);
        assertThat(count(db, "stage_import_copy_receipts")).isEqualTo(1);
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(1);
    }

    @Test
    void legacySuccessfulAdmissionWithoutItsJoinedReceiptIsNotAnIdempotentSuccess() throws Exception {
        var db = previousSchema();
        var fixture = openLegacyCopy(db);
        byte[] result = {7};
        // An old isolated history has a successful terminal record but no matching joined receipt.
        try (var c = db.getConnection(); var s = c.prepareStatement("""
                UPDATE stage_import_copy_admissions SET closed_kind='RESULT',closed_succeeded=TRUE,
                    closed_result_sha256=?,closed_result_bytes=? WHERE import_id=?
                """)) {
            s.setString(1, Sha256Digests.sha256Hex(result));
            s.setBytes(2, result);
            s.setObject(3, fixture.manifest().importId());
            assertThat(s.executeUpdate()).isEqualTo(1);
        }
        upgradeSchema(db);
        requireUnresolvedLegacyCopy(fixture);
        assertThatThrownBy(() -> fixture.store().join(fixture.request(), result, true, USER, fixture.owner()))
                .hasMessageContaining("Stage copy evidence lineage is incomplete");
        assertThat(count(db, "stage_import_copy_receipts")).isEqualTo(1);
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(1);
    }

    @Test
    void legacyClosedResultWithChangedBytesDoesNotProveJoinedCopy() throws Exception {
        var db = previousSchema();
        var fixture = openLegacyCopy(db);
        fixture.store().join(fixture.request(), new byte[]{7}, true, USER, fixture.owner());
        // Historical fixture of inconsistent retained bytes, before terminal immutability was added.
        try (var c = db.getConnection(); var s = c.prepareStatement("""
                UPDATE stage_import_copy_admissions SET closed_result_bytes=? WHERE import_id=?
                """)) {
            s.setBytes(1, new byte[]{8});
            s.setObject(2, fixture.manifest().importId());
            assertThat(s.executeUpdate()).isEqualTo(1);
        }
        upgradeSchema(db);
        requireUnresolvedLegacyCopy(fixture);
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(1);
    }

    @Test
    void legacyExactJoinedResultRemainsReadableAndReplaysAfterUpgrade() throws Exception {
        var db = previousSchema();
        var fixture = openLegacyCopy(db);
        byte[] result = {7};
        fixture.store().join(fixture.request(), result, true, USER, fixture.owner());
        upgradeSchema(db);
        var state = fixture.store().read(fixture.manifest().importId(), fixture.manifest().sha256(), USER, fixture.owner());
        assertThat(state.joinedSources()).containsExactly(fixture.request().sourceSha256());
        fixture.store().join(fixture.request(), result, true, USER, fixture.owner());
        assertThatThrownBy(() -> fixture.store().join(fixture.request(), new byte[]{8}, true, USER, fixture.owner()))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(count(db, "managed_file_reference_roots")).isEqualTo(1);
    }

    private static LegacyCopy openLegacyCopy(DataSource db) {
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var owner = anchors.tryAcquire("stage-historical", "owner", "incarnation", Duration.ofMinutes(5)).orElseThrow();
        var manifest = manifest(owner, "historical.png");
        store.seal(manifest, USER, owner);
        var request = verificationRequest(store, manifest, owner, "historical-attempt");
        var source = manifest.sources().get(0);
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "image/png");
        store.prepare(request, receipt, USER, owner);
        current.verified = true;
        store.verify(request, new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/"
                + object.tenantScope() + "/" + "a".repeat(64) + "/" + object.checksum()), USER, owner);
        current.joined = true;
        return new LegacyCopy(store, manifest, request, owner);
    }

    private static void requireUnresolvedLegacyCopy(LegacyCopy fixture) {
        assertThatThrownBy(() -> fixture.store().read(fixture.manifest().importId(), fixture.manifest().sha256(),
                USER, fixture.owner())).hasMessageContaining("Stage copy evidence lineage is incomplete");
    }

    private record LegacyCopy(JdbcStageImportStore store, StageImportManifest manifest,
            StageImportAccess.Request request, ExecutionAnchor owner) {}

    private static DataSource previousSchema() throws Exception {
        var db = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(db).locations("classpath:db/migration").target("186").load().migrate();
        return db;
    }

    private static void upgradeSchema(DataSource db) {
        var evidenceMigration = Flyway.configure().dataSource(db).locations("classpath:db/migration")
                .target("187").load();
        assertThat(evidenceMigration.migrate().migrationsExecuted).isEqualTo(1);
        assertThat(evidenceMigration.info().current().getVersion().getVersion()).isEqualTo("187");

        var migration = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        int pending = migration.info().pending().length;
        assertThat(migration.migrate().migrationsExecuted).isEqualTo(pending);
        migration.validate();
        assertThat(migration.info().pending()).isEmpty();
        assertThat(migration.migrate().migrationsExecuted).isZero();
    }

    static void verifyPositiveFileEvidence(DataSource db, Runnable upgrade) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        var current = new CurrentAuthority();
        var store = new JdbcStageImportStore(db, new JdbcExecutionTransactionFence(), current);
        var owner = anchors.tryAcquire("stage-retention", "owner", "incarnation", Duration.ofMinutes(5)).orElseThrow();
        var manifest = manifest(owner, "retained.png");
        var source = manifest.sources().get(0);
        store.seal(manifest, USER, owner);
        var first = verificationRequest(store, manifest, owner, "first-verifier");
        var object = new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "a".repeat(64), source.sizeBytes());
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(), object, BACKEND, "image/png");
        var verified = new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/" + object.tenantScope()
                + "/" + "a".repeat(64) + "/" + object.checksum());
        store.prepare(first, receipt, USER, owner);
        current.verified = true;
        store.verify(first, verified, USER, owner);
        upgrade.run();
        assertThat(store.read(manifest.importId(), manifest.sha256(), USER, owner).joinedSources()).isEmpty();
        assertThat(store.openAttempts(manifest.importId(), manifest.sha256(), USER, owner)).containsExactly(first.attempt());
        requireRetained(db, "UPDATE stage_import_copy_admissions SET redeemed=FALSE");
        requireRetained(db, "UPDATE stage_import_copy_admissions SET owner_fencing_token=owner_fencing_token+1");
        requireRetained(db, "UPDATE stage_import_copy_receipts SET content_bytes=content_bytes+1");
        requireRetained(db, "UPDATE stage_import_copy_receipts SET governed_file_uri=NULL,verified_nonce_sha256=NULL");
        requireRetained(db, "UPDATE stage_import_copy_receipts SET joined_nonce_sha256=verified_nonce_sha256,"
                + "joined_result_sha256=repeat('a',64)");
        requireRetained(db, "DELETE FROM stage_import_copy_receipts");
        requireRetained(db, "TRUNCATE stage_import_copy_receipts");
        current.joined = true;
        store.closePredecessor(manifest.importId(), manifest.sha256(), first.attempt(), new byte[]{1}, USER, owner);
        var replacement = verificationRequest(store, manifest, owner, "replacement-verifier");
        assertThat(store.prepare(replacement, receipt, USER, owner)).isEqualTo(receipt);
        assertThat(store.verify(replacement, verified, USER, owner)).isEqualTo(verified);
        store.join(replacement, new byte[]{2}, true, USER, owner);
        store.join(replacement, new byte[]{2}, true, USER, owner);
        assertThat(store.read(manifest.importId(), manifest.sha256(), USER, owner).joinedSources())
                .containsExactly(source.sha256());
        try (var c = db.getConnection(); var s = c.createStatement();
             var rows = s.executeQuery("SELECT prepared_nonce_sha256<>verified_nonce_sha256,"
                     + "verified_nonce_sha256=joined_nonce_sha256 FROM stage_import_copy_receipts")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
            assertThat(rows.getBoolean(2)).isTrue();
        }
        requireRetained(db, "UPDATE stage_import_copy_admissions SET closed_result_bytes=decode('ff','hex')"
                + " WHERE closed_kind='RESULT'");
        requireRetained(db, "UPDATE stage_import_copy_receipts SET joined_result_sha256=NULL,joined_nonce_sha256=NULL");
        requireRetained(db, "TRUNCATE stage_import_copy_admissions CASCADE");
        var binding = new StageImportStore.StageWriteIntent("child-retention", "table-uuid", "catalog", "schema", "table",
                "attachment", "physical", "catalog-incarnation", 1, 0, "b".repeat(64), "c".repeat(64), 1);
        store.bindWrite(manifest.importId(), manifest.sha256(), binding, USER, owner);
        requireRetained(db, "DELETE FROM query_evidence_retention WHERE owner_kind='STAGE_IMPORT'");
        requireRetained(db, "UPDATE query_evidence_retention SET owner_id='other' WHERE owner_kind='STAGE_IMPORT'");
        requireRetained(db, "TRUNCATE query_evidence_retention");
        requireRetained(db, "TRUNCATE query_state_journal");
        current.committed = true;
        var publication = new StageImportStore.SnapshotPublication("table-uuid", 1, "d".repeat(64),
                manifest.sha256(), "e".repeat(64));
        assertThat(store.publish(manifest.importId(), manifest.sha256(), publication, USER, owner).published())
                .contains(publication);
        assertThat(store.publish(manifest.importId(), manifest.sha256(), publication, USER, owner).published())
                .contains(publication);
        assertThat(count(db, "query_evidence_retention")).isZero();
        assertThat(count(db, "stage_import_snapshot_blob_roots")).isEqualTo(1);
        requireRetained(db, "UPDATE stage_import_snapshot_blob_roots SET content_bytes=content_bytes+1");
        requireRetained(db, "DELETE FROM stage_import_snapshot_blob_roots");
        requireRetained(db, "TRUNCATE stage_import_snapshot_blob_roots");
        assertThat(count(db, "stage_import_snapshot_blob_roots")).isEqualTo(1);
        assertThat(count(db, "stage_import_copy_receipts")).isEqualTo(1);
        assertThat(count(db, "stage_import_copy_admissions")).isEqualTo(2);
        try (var c = db.getConnection(); var s = c.createStatement();
             var rows = s.executeQuery("SELECT legacy_unknown,physical_gc_enabled FROM managed_file_reachability_policy")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isTrue();
            assertThat(rows.getBoolean(2)).isFalse();
        }
    }

    private static StageImportAccess.Request verificationRequest(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor owner, String task) {
        var attempt = new StageImportAccess.Attempt(owner.executionId(), task, "worker", "worker-domain", "worker-i",
                owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(), 1, System.currentTimeMillis() + 60_000,
                "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
        String source = manifest.sources().get(0).sha256();
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source, attempt,
                store.issue(manifest.importId(), manifest.sha256(), source, attempt, USER, owner));
        store.redeem(request, USER, owner);
        return request;
    }

    /** Ordinary database-integrity regression in an isolated fixture; never commit the attempted invalid change. */
    private static void requireRetained(DataSource db, String sql) {
        assertThatThrownBy(() -> {
            try (var connection = db.getConnection(); var statement = connection.createStatement()) {
                connection.setAutoCommit(false);
                try {
                    statement.execute(sql);
                    statement.execute("SET CONSTRAINTS ALL IMMEDIATE");
                } finally {
                    connection.rollback();
                }
            }
        }).isInstanceOf(java.sql.SQLException.class);
    }

    private static StageImportStore.StageWriteIntent prepare(JdbcStageImportStore store, StageImportManifest manifest,
            ExecutionAnchor anchor, CurrentAuthority current, long base, String child, String content) {
        assertThat(store.seal(manifest, USER, anchor).manifest()).isEqualTo(manifest);
        var source = manifest.sources().get(0);
        var attempt = new StageImportAccess.Attempt(anchor.executionId(), "task-" + child, "worker", "worker-domain",
                "worker-i", anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), 1,
                System.currentTimeMillis() + 60_000, "a".repeat(64), StagePublicationMode.GOVERNED_CONTENT);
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
                Instant.EPOCH, "profile", PROFILE, 1, "table-uuid", BACKEND, StagePublicationMode.GOVERNED_CONTENT, Instant.EPOCH,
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
    private static final class CurrentAuthority implements StageImportTransactionAuthority {
        private boolean allowed = true;
        private boolean verified;
        private boolean joined;
        private boolean committed;

        @Override public void requireCurrent(Connection c, StageImportManifest m, UserIdentity u) {
            if (!allowed) throw new AccessDeniedException("revoked Stage access");
        }
        @Override public StageImportAccess.PredecessorIssuance predecessorIssuance(Connection connection,
                StageImportManifest manifest, StageImportAccess.Attempt predecessor) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Fixture does not own original Stage predecessor issuance");
        }
        @Override public void requireAttempt(Connection c, StageImportManifest m, StageImportAccess.Attempt a) { }

        @Override public void requireVerified(Connection c, StageImportManifest m, StageImportAccess.Attempt a,
                StageImportManifest.VerifiedCopy r) {
            if (!verified) throw new IllegalStateException("no readback proof");
        }
        @Override public java.util.Optional<StageImportAccess.JoinedExactPublication> requireJoined(
                Connection c, StageImportManifest m, StageImportAccess.Attempt a, String sourceSha256,
                byte[] result, boolean succeeded) {
            if (!joined) throw new IllegalStateException("no joined worker proof");
            return java.util.Optional.empty();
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
