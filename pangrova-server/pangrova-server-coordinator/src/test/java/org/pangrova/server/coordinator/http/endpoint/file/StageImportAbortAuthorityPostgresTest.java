package org.pangrova.server.coordinator.http.endpoint.file;

import javax.sql.DataSource;
import org.pangrova.coordinator.file.importing.StageImportCurrentAuthority;
import org.pangrova.coordinator.file.importing.enums.StageSubjectGuard;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportBaseReader;
import org.pangrova.persistence.workflow.postgresql.file.JdbcStageImportAuthority;
import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class StageImportAbortAuthorityPostgresTest {
    @Test
    void exactRetiredPrewriteConflictCanAbortWithoutFabricatingARedoIntent() throws Exception {
        exactRetiredPrewriteConflictCanAbortWithoutFabricatingARedoIntent(MigratedPostgres.create());
    }

    // The same positive contract can be qualified against an independently migrated PostgreSQL test host.
    void exactRetiredPrewriteConflictCanAbortWithoutFabricatingARedoIntent(DataSource db) throws Exception {
        UUID id = UUID.randomUUID();
        var source = new StageImportManifest.Source("file.bin", "v1", "opaque", 5);
        var manifest = new StageImportManifest(id, "tenant", "alice", "stage-import:" + id, UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, "table", "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT, Instant.EPOCH,
                List.of(source));
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5),
                manifest.backendSha256(), "application/octet-stream");
        var verified = new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/"
                + receipt.object().tenantScope() + "/" + "a".repeat(64) + "/" + receipt.object().checksum());
        var plan = StageImportRows.plan(manifest, List.of(verified), Set.of(source.sha256()),
                new StageImportRows.Target("catalog", "schema", "table", "file"));
        var binding = new StageImportStore.StageWriteIntent(plan.childExecutionId(), "table", "catalog", "schema",
                "table", "file", "physical", "catalog-incarnation", 1, 7, plan.rowManifestSha256(),
                plan.sqlSha256(), plan.expectedRows());
        var state = new StageImportStore.State(manifest, List.of(receipt), List.of(verified), Set.of(source.sha256()),
                Optional.of(binding), Optional.empty(), false);
        var destination = new StageImportJobStore.Destination(manifest.destinationTableId(),
                new StageImportRows.Target("catalog", "schema", "table", "file"), "physical", "catalog-incarnation",
                1, 7);
        var submission = new StageImportJobStore.Submission(id, manifest.tenantId(), manifest.principal(),
                manifest.stageId(), manifest.stageRevision(), manifest.profileName(), manifest.profileIncarnation(),
                manifest.profileRevision(), destination, manifest.backendSha256(), StagePublicationMode.GOVERNED_CONTENT,
                StageSourceSelection.discoverCurrent(List.of(source.relativePath())));
        try (var c = db.getConnection();
                var job = c.prepareStatement("""
                        INSERT INTO stage_import_jobs(import_id,tenant_id,principal,execution_id,submission_json,
                            discovered_at,manifest_sha256,child_submission_started)
                        VALUES(?,?,?,?,?::jsonb,clock_timestamp(),?,TRUE)
                        """);
                var hold = c.prepareStatement("""
                        INSERT INTO query_evidence_retention(execution_id,owner_kind,owner_id)
                        VALUES(?,'STAGE_IMPORT',?)
                        """)) {
            job.setObject(1, id);
            job.setString(2, manifest.tenantId());
            job.setString(3, manifest.principal());
            job.setString(4, manifest.executionId());
            job.setString(5, JsonMapperFactory.create().writeValueAsString(submission));
            job.setString(6, manifest.sha256());
            job.executeUpdate();
            hold.setString(1, plan.childExecutionId());
            hold.setString(2, id.toString());
            hold.executeUpdate();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var child = anchors.tryAcquire(plan.childExecutionId(), "owner", "incarnation", Duration.ofMinutes(5))
                .orElseThrow();
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 10, 4, 24, 128))) {
            var request = new QueryAcceptanceRequest("alice", StageImportRows.idempotencyKeyDigest(id),
                    StageImportRows.requestFingerprint(manifest, plan));
            journal.acceptFencedQuerySync(new QueryStateEvent(JournalEventContext.create(1, "owner"),
                    plan.childExecutionId(), plan.sql(), null, "QUEUED", null,
                    QueryAcceptance.pending(request, plan.childExecutionId(), 60_000)), child);
            journal.appendOwnedTerminalSync(new QueryStateEvent(JournalEventContext.create(2, "owner"),
                    plan.childExecutionId(), null, null, "FAILED", null, null,
                    new QueryTerminalOutcome(ResultDisposition.NONE,
                            new QueryFailure("DML-0002", "USER_ERROR", "destination advanced"), null)), child);
        }
        var current = new StageImportCurrentAuthority(new StageImportCurrentAuthority.Dependencies(
                null, null, null, null, null, null, null, StageSubjectGuard.PUBLICATION_TRANSACTION),
                new JdbcStageImportBaseReader(db),
                new CatalogRegistry(memoryTableStores(), null),
                manifest.backendSha256(), StagePublicationMode.GOVERNED_CONTENT);
        var authority = new JdbcStageImportAuthority(current);
        var actor = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            assertThatThrownBy(() -> authority.requireAborted(c, state, actor))
                    .isInstanceOf(AccessDeniedException.class);
            c.rollback();
        }
        assertThat(anchors.releaseLocallyDrainedQuery(child)).isTrue();
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            authority.requireAborted(c, state, actor);
            assertThat(c.isClosed()).isFalse();
            assertThat(c.getAutoCommit()).isFalse();
            c.commit();
        }
        // The real receipt trigger itself forbids fabricating a pending record without its journal owner.
        assertThatThrownBy(() -> {
            try (var c = db.getConnection(); var insert = c.prepareStatement("""
                    INSERT INTO write_commit_receipts(query_id,tenant_id,catalog_name,table_name,write_mode,
                        base_snapshot_id,commit_fingerprint,state,copy_write,cdc_write)
                    VALUES(?,'tenant','catalog','schema.table','INSERT',7,?,'PENDING',FALSE,FALSE)
                    """)) {
                insert.setString(1, plan.childExecutionId());
                insert.setString(2, "d".repeat(64));
                insert.executeUpdate();
            }
        }).isInstanceOf(java.sql.SQLException.class).hasMessageContaining("exact journal authority");
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT terminal_outcome #>> '{error,errorCode}' FROM query_state_journal
                WHERE query_id=? AND state='FAILED'
                """)) {
            query.setString(1, plan.childExecutionId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("DML-0002");
            }
        }
    }
}
