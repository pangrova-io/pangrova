package org.pangrova.persistence.query.postgresql.transaction;

import org.junit.jupiter.api.Test;
import org.flywaydb.core.Flyway;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PG durability; observations are synthetic fixture evidence, not a qualified Native producer. */
class JdbcManagedFileInventoryAuthorityTest {
    private static final ExecutionTransactionFence EXECUTION_FENCE = new JdbcExecutionTransactionFence();
    private static final String TENANT = "tenant";
    private static final String SCOPE = Sha256Digests.sha256Hex(TENANT);
    private static final String A = "a".repeat(64);
    private static final String B = "b".repeat(64);
    private static final String C = "c".repeat(64);
    private static final byte[] MANIFEST = HexFormat.of().parseHex("dd".repeat(32));

    @Test
    void ordinaryRowMutationPublicationRequiresItsOriginalPositiveVersionAndLiveOwner() throws Exception {
        var source = MigratedPostgres.create();
        for (String mode : List.of("UPDATE", "MERGE")) {
            var current = intent(source, "current-" + mode, 1, mode, new byte[]{1});
            var initial = intent(source, "initial-" + mode, 0, mode, new byte[]{2});
            try (var connection = source.getConnection()) {
                connection.setAutoCommit(false);
                long token = current.owner().fencingToken();
                assertThatThrownBy(() -> JdbcWriteCommitJournal.markOrdinarySourcePublication(
                        connection, current.entry(), token + 1)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> JdbcWriteCommitJournal.markOrdinarySourcePublication(
                        connection, initial.entry(), initial.owner().fencingToken()))
                        .isInstanceOf(IllegalStateException.class);
                JdbcWriteCommitJournal.markOrdinarySourcePublication(connection, current.entry(), token);
                try (var query = connection.prepareStatement("""
                        SELECT query_id FROM write_commit_journal WHERE write_mode=? AND publication_started
                        """)) {
                    query.setString(1, mode);
                    try (var result = query.executeQuery()) {
                        assertThat(result.next()).isTrue();
                        assertThat(result.getString(1)).isEqualTo(current.entry().queryId());
                        assertThat(result.next()).isFalse();
                    }
                }
                connection.rollback();
            }
        }
    }

    @Test
    void exactWinnerEvidenceAndAppendInheritanceRemainConservativeForUnknownWrites() throws Exception {
        var source = MigratedPostgres.create();
        String incarnation = UUID.randomUUID().toString();
        var first = intent(source, "create", 0, "INSERT", new byte[]{1}, new byte[]{2});
        assertThat(coverage(source, "write", first.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        var firstInventory = new JdbcManagedFileInventoryAuthority.VerifiedInventory(List.of(
                attempt(first, 0, A, 1, List.of(object(A, 5))),
                attempt(first, 1, B, 1, List.of(object(A, 5), object(B, 7)))));
        var wrong = new JdbcManagedFileInventoryAuthority.VerifiedInventory(List.of(
                attempt(first, 1, A, 1, List.of(object(A, 5))),
                attempt(first, 0, B, 1, List.of(object(B, 7)))));
        assertThatThrownBy(() -> verify(source, first, wrong)).isInstanceOf(IllegalArgumentException.class);
        var wrongTenant = new JdbcManagedFileInventoryAuthority.VerifiedInventory(List.of(
                attempt(first, 0, A, 1, List.of(new JdbcManagedFileInventoryAuthority.ContentIdentity(
                        "f".repeat(64), A, 5))), attempt(first, 1, B, 1, List.of(object(B, 7)))));
        assertThatThrownBy(() -> verify(source, first, wrongTenant)).isInstanceOf(IllegalArgumentException.class);
        assertThat(coverage(source, "write", first.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        var stale = new ExecutionAnchor(first.owner().executionId(), "other-owner", first.owner().ownerIncarnation(),
                first.owner().fencingToken(), first.owner().acquiredAt(), first.owner().expiresAt());
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> JdbcManagedFileInventoryAuthority.recordVerified(
                    connection, null, first.owner(), first.entry().commitFingerprint(), firstInventory))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> JdbcManagedFileInventoryAuthority.recordVerified(
                    connection, EXECUTION_FENCE, stale, first.entry().commitFingerprint(), firstInventory))
                    .isInstanceOf(RuntimeException.class);
            connection.rollback();
        }
        verify(source, first, firstInventory);
        verify(source, first, firstInventory);
        var conflicting = new JdbcManagedFileInventoryAuthority.VerifiedInventory(List.of(
                attempt(first, 0, A, 1, List.of(object(A, 6))),
                attempt(first, 1, B, 1, List.of(object(B, 7)))));
        assertThatThrownBy(() -> verify(source, first, conflicting)).isInstanceOf(IllegalStateException.class);
        assertThat(coverage(source, "write", first.entry().commitFingerprint())).isEqualTo("COMPLETE");
        publish(source, incarnation, first, "table-a", 2, null);
        String firstFingerprint = first.entry().commitFingerprint();
        assertThat(coverage(source, "snapshot", firstFingerprint)).isEqualTo("COMPLETE");
        assertThat(roots(source, firstFingerprint)).containsExactly(A, B);
        assertThatThrownBy(() -> verify(source, first, firstInventory)).isInstanceOf(IllegalStateException.class);

        var append = intent(source, "append", 1, "INSERT", new byte[]{3});
        verify(source, append, inventory(append, C, 1, List.of(object(C, 11))));
        publish(source, incarnation, append, "table-a", 3, firstFingerprint);
        String appendFingerprint = append.entry().commitFingerprint();
        assertThat(coverage(source, "snapshot", appendFingerprint)).isEqualTo("COMPLETE");
        assertThat(roots(source, appendFingerprint)).containsExactly(A, B, C);

        // A write without a real observation is UNKNOWN even when the parent is complete.
        var unknown = intent(source, "unknown", 2, "INSERT", new byte[]{4});
        publish(source, incarnation, unknown, "table-a", 4, appendFingerprint);
        String unknownFingerprint = unknown.entry().commitFingerprint();
        assertThat(coverage(source, "snapshot", unknownFingerprint)).isEqualTo("UNKNOWN");
        assertThat(roots(source, unknownFingerprint)).containsExactly(A, B, C);

        var afterUnknown = intent(source, "after-unknown", 3, "INSERT", new byte[]{5});
        verify(source, afterUnknown, inventory(afterUnknown, A, 1, List.of(object("e".repeat(64), 13))));
        publish(source, incarnation, afterUnknown, "table-a", 5, unknownFingerprint);
        assertThat(coverage(source, "snapshot", afterUnknown.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(roots(source, afterUnknown.entry().commitFingerprint())).containsExactly(A, B, C, "e".repeat(64));

        var overwrite = intent(source, "overwrite", 4, "OVERWRITE", new byte[]{6});
        verify(source, overwrite, inventory(overwrite, B, 1, List.of(object(A, 5))));
        publish(source, incarnation, overwrite, "table-a", 1, null);
        assertThat(coverage(source, "snapshot", overwrite.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(roots(source, overwrite.entry().commitFingerprint())).containsExactly(A);

        // A durable header without every elected attempt and exact roots is never complete.
        var partial = intent(source, "partial", 0, "INSERT", new byte[]{7});
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "INSERT INTO managed_file_verified_write_inventories "
                        + "(fingerprint,inventory_sha256,inspected_rows,object_count) VALUES (?,?,?,?)")) {
            statement.setString(1, partial.entry().commitFingerprint());
            statement.setString(2, A);
            statement.setLong(3, 1);
            statement.setInt(4, 1);
            statement.executeUpdate();
        }
        assertThat(coverage(source, "write", partial.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        publish(source, incarnation, partial, "table-partial", 1, null);
        assertThat(coverage(source, "snapshot", partial.entry().commitFingerprint())).isEqualTo("UNKNOWN");

        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.execute("UPDATE managed_file_reachability_policy "
                    + "SET legacy_unknown=FALSE")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> statement.execute("DELETE FROM managed_file_write_blob_roots"))
                    .isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> statement.execute("TRUNCATE managed_file_snapshot_blob_roots"))
                    .isInstanceOf(SQLException.class);
            try (var result = statement.executeQuery(
                    "SELECT legacy_unknown,physical_gc_enabled FROM managed_file_reachability_policy")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(1)).isTrue();
                assertThat(result.getBoolean(2)).isFalse();
            }
            try (var result = statement.executeQuery("SELECT count(*) FROM managed_file_reference_roots")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(1)).isGreaterThan(0);
            }
        }
    }

    @Test
    void upgradeBackfillsUnobservedRedoAndPurgedHistoricalSnapshotAsUnknown() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("170").load().migrate();
        String incarnation = UUID.randomUUID().toString();
        var legacy = historicalIntent(source, "legacy", 0, "INSERT", new byte[]{8});
        publish(source, incarnation, legacy, "legacy-table", 1, null);
        var pending = historicalIntent(source, "old-pending", 0, "INSERT", new byte[]{9});
        var purged = historicalIntent(source, "old-purged", 0, "INSERT", new byte[]{10});
        publish(source, incarnation, purged, "purged-table", 1, null);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "DELETE FROM write_commit_journal WHERE query_id=?")) {
            statement.setString(1, purged.entry().queryId());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        var migration = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("171").load().migrate();
        assertThat(migration.migrationsExecuted).isEqualTo(1);
        assertThat(coverage(source, "write", legacy.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(coverage(source, "write", pending.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(coverage(source, "snapshot", legacy.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(coverage(source, "snapshot", purged.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        assertThat(roots(source, purged.entry().commitFingerprint())).isEmpty();
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT legacy_unknown,physical_gc_enabled "
                     + "FROM managed_file_reachability_policy")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getBoolean(1)).isTrue();
            assertThat(result.getBoolean(2)).isFalse();
        }
        assertThat(Flyway.configure().dataSource(source).locations("classpath:db/migration")
                .target("171").load().migrate().migrationsExecuted).isZero();
    }

    @Test
    void stageChildRootsSurviveDelayedCallbackAndOrdinaryAppendWithoutPromotingCoverage() throws Exception {
        var source = MigratedPostgres.create();
        String incarnation = UUID.randomUUID().toString();
        var first = intent(source, "stage-child", 0, "INSERT", new byte[]{11});
        stageCopy(source, first, incarnation, "physical-a", true);
        publish(source, incarnation, first, "physical-a", 1, null);
        String stage = first.entry().commitFingerprint();
        assertThat(roots(source, stage)).containsExactly(A);
        assertThat(coverage(source, "write", stage)).isEqualTo("UNKNOWN");
        assertThat(coverage(source, "snapshot", stage)).isEqualTo("UNKNOWN");
        var append = intent(source, "ordinary-append", 1, "INSERT", new byte[]{12});
        publish(source, incarnation, append, "physical-a", 2, stage);
        assertThat(roots(source, append.entry().commitFingerprint())).containsExactly(A);
        var overwrite = intent(source, "ordinary-overwrite", 2, "OVERWRITE", new byte[]{13});
        publish(source, incarnation, overwrite, "physical-a", 1, null);
        assertThat(roots(source, overwrite.entry().commitFingerprint())).isEmpty();

        // Contradictory synthetic Native fixture claims no objects; it cannot erase a proved Stage root.
        var disagreement = intent(source, "disagreement", 0, "INSERT", new byte[]{19});
        stageCopy(source, disagreement, incarnation, "physical-c", true);
        verify(source, disagreement, inventory(disagreement, B, 1, List.of()));
        publish(source, incarnation, disagreement, "physical-c", 1, null);
        assertThat(roots(source, disagreement.entry().commitFingerprint())).containsExactly(A);
        assertThat(coverage(source, "snapshot", disagreement.entry().commitFingerprint())).isEqualTo("UNKNOWN");
        var mismatch = intent(source, "different-physical-id", 0, "INSERT", new byte[]{14});
        stageCopy(source, mismatch, incarnation, "old-table", true);
        publish(source, incarnation, mismatch, "recreated-table", 1, null);
        assertThat(roots(source, mismatch.entry().commitFingerprint())).isEmpty();
        var noProof = intent(source, "different-sql", 0, "INSERT", new byte[]{15});
        stageCopy(source, noProof, incarnation, "physical-b", false);
        publish(source, incarnation, noProof, "physical-b", 1, null);
        assertThat(roots(source, noProof.entry().commitFingerprint())).isEmpty();
    }

    @Test
    void upgradeRetainsPublishedStageAndItsExactAppendDescendantsAfterRedoPurge() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        var flyway = Flyway.configure().dataSource(source).locations("classpath:db/migration");
        flyway.target("171").load().migrate();
        String incarnation = UUID.randomUUID().toString();
        var stage = historicalIntent(source, "historical-stage", 0, "INSERT", new byte[]{16});
        UUID id = historicalStageCopy(source, stage, incarnation, "physical", true);
        // Simulate a prior receipt under V171 claiming empty inventory despite a joined Stage reference.
        historicalVerifiedEmptyInventory(source, stage, B);
        publish(source, incarnation, stage, "physical", 1, null);
        String fingerprint = stage.entry().commitFingerprint();
        var append = historicalIntent(source, "historical-append", 1, "INSERT", new byte[]{17});
        historicalVerifiedEmptyInventory(source, append, C);
        publish(source, incarnation, append, "physical", 2, fingerprint);
        var overwrite = historicalIntent(source, "overwrite", 2, "OVERWRITE", new byte[]{18});
        publish(source, incarnation, overwrite, "physical", 1, null);
        execute(source, "UPDATE stage_import_manifests SET snapshot_version=1,commit_identity=?,"
                + "snapshot_manifest_sha256=? WHERE import_id=?", fingerprint, HexFormat.of().formatHex(MANIFEST), id);
        execute(source, "DELETE FROM query_evidence_retention WHERE owner_id=?", id.toString());
        execute(source, "DELETE FROM write_commit_journal WHERE query_id=?", stage.entry().queryId());
        execute(source, "DELETE FROM query_state_journal WHERE query_id=?", stage.entry().queryId());
        assertThat(roots(source, fingerprint)).isEmpty();
        assertThat(coverage(source, "snapshot", append.entry().commitFingerprint())).isEqualTo("COMPLETE");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("172").load().migrate();
        assertThat(roots(source, fingerprint)).containsExactly(A);
        assertThat(roots(source, append.entry().commitFingerprint())).containsExactly(A);
        assertThat(roots(source, overwrite.entry().commitFingerprint())).isEmpty();
        assertThat(coverage(source, "snapshot", append.entry().commitFingerprint())).isEqualTo("UNKNOWN");
    }

    /** Durable control facts fixture; no claimed Native inventory, cloud object, or deletion authority. */
    private static UUID stageCopy(DataSource source, Intent intent, String incarnation, String physicalId,
            boolean exactSql) throws SQLException {
        return stageCopy(source, intent, incarnation, physicalId, exactSql, false);
    }

    /** Historical V171 has no publication-mode field; its original fixture is deliberately pre-mode. */
    private static UUID historicalStageCopy(DataSource source, Intent intent, String incarnation, String physicalId,
            boolean exactSql) throws SQLException {
        return stageCopy(source, intent, incarnation, physicalId, exactSql, true);
    }

    private static UUID stageCopy(DataSource source, Intent intent, String incarnation, String physicalId,
            boolean exactSql, boolean historicalV171) throws SQLException {
        UUID id = UUID.randomUUID();
        String sql = "test child " + id;
        String child = intent.entry().queryId();
        String sqlHash = Sha256Digests.sha256Hex(sql);
        String nonce = Sha256Digests.sha256Hex("nonce:" + child);
        String manifestJson = historicalV171 ? "{\"principal\":\"principal\"}"
                : "{\"principal\":\"principal\",\"publicationMode\":\"GOVERNED_CONTENT\"}";
        String attemptJson = historicalV171 ? "{}" : "{\"publicationMode\":\"GOVERNED_CONTENT\"}";
        execute(source, "INSERT INTO stage_import_manifests(import_id,tenant_id,execution_id,manifest_sha256,"
                + "manifest_json,table_id) VALUES (?,'tenant',?,?,?::jsonb,'control-id')",
                id, "parent-" + child, C, manifestJson);
        execute(source, "INSERT INTO stage_import_manifest_sources VALUES (?,?,'source.png','version','etag',7)", id, A);
        execute(source, "INSERT INTO stage_import_copy_admissions(nonce_sha256,import_id,source_sha256,"
                + "manifest_sha256,attempt_json,execution_id,task_id,owner_id,owner_incarnation,owner_fencing_token,"
                + "deadline_epoch_ms,redeemed,closed_result_sha256,closed_succeeded,closed_result_bytes,closed_kind) "
                + "VALUES (?,?,?,?,?::jsonb,?,'task','owner','inc',1,1,true,?,true,decode('01','hex'),'RESULT')",
                nonce, id, A, C, attemptJson, "parent-" + child, Sha256Digests.sha256Hex(new byte[]{1}));
        execute(source, "INSERT INTO stage_import_copy_receipts VALUES (?,'tenant',?,?,?,7,'image/png',?,?,?,"
                + "'fixture-uri',?,?)", id, A, SCOPE, A, B, nonce, nonce, Sha256Digests.sha256Hex(new byte[]{1}), nonce);
        String modeColumn = historicalV171 ? "" : ",publication_mode";
        String modeValue = historicalV171 ? "" : ",'GOVERNED_CONTENT'";
        execute(source, "INSERT INTO stage_import_write_bindings(import_id,child_execution_id,binding_json"
                + modeColumn + ") VALUES (?,?,jsonb_build_object("
                + "'childExecutionId',?::text,'destinationTableId','control-id','physicalTableId',?::text,"
                + "'catalogName','files','catalogIncarnation',?::text,'catalogRevision',1,'schemaName','db',"
                + "'tableName','records','baseVersion',0,'sqlSha256',?::text,'rowManifestSha256',?::text)"
                + modeValue + ")", id, child, child, physicalId, incarnation, sqlHash, B);
        execute(source, "INSERT INTO query_evidence_retention VALUES (?,'STAGE_IMPORT',?)", child, id.toString());
        execute(source, "INSERT INTO query_state_journal(query_id,sql_text,state,timestamp_ms,principal,event_id,"
                + "idempotency_key_digest,request_fingerprint,acceptance_receipt_json,retention_ms) "
                + "VALUES (?,?,'QUEUED',1,'principal',gen_random_uuid(),?,?,'{}',1)", child, exactSql ? sql : "different",
                Sha256Digests.sha256Hex("stage-import-child:" + id),
                Sha256Digests.sha256Hex("stage-import-child-v1:" + C + ":" + sqlHash + ":" + B));
        return id;
    }

    private static void execute(DataSource source, String sql, Object... values) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(sql)) {
            for (int index = 0; index < values.length; index++) statement.setObject(index + 1, values[index]);
            statement.executeUpdate();
        }
    }

    private static JdbcManagedFileInventoryAuthority.ContentIdentity object(String hash, long size) {
        return new JdbcManagedFileInventoryAuthority.ContentIdentity(SCOPE, hash, size);
    }

    private static JdbcManagedFileInventoryAuthority.VerifiedInventory inventory(Intent intent, String attempt,
            long rows, List<JdbcManagedFileInventoryAuthority.ContentIdentity> objects) {
        return new JdbcManagedFileInventoryAuthority.VerifiedInventory(List.of(attempt(intent, 0, attempt, rows, objects)));
    }

    private static JdbcManagedFileInventoryAuthority.VerifiedAttempt attempt(Intent intent, int index, String attempt,
            long rows, List<JdbcManagedFileInventoryAuthority.ContentIdentity> objects) {
        return new JdbcManagedFileInventoryAuthority.VerifiedAttempt(index,
                Sha256Digests.sha256Hex(intent.entry().fragments().get(index)), attempt,
                Sha256Digests.sha256Hex("fixture-receipt-" + attempt), rows, objects);
    }

    private static void verify(DataSource source, Intent intent,
            JdbcManagedFileInventoryAuthority.VerifiedInventory inventory) throws SQLException {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try {
                JdbcManagedFileInventoryAuthority.recordVerified(
                        connection, EXECUTION_FENCE, intent.owner(), intent.entry().commitFingerprint(), inventory);
                connection.commit();
            } catch (RuntimeException | SQLException failure) {
                connection.rollback();
                throw failure;
            }
        }
    }

    private static Intent intent(DataSource source, String id, long base, String mode, byte[]... fragments) {
        var intent = createIntent(source, id, base, mode, fragments);
        new JdbcWriteCommitJournal(source).recordIntent(intent.entry());
        return intent;
    }

    /** Seeds only the complete single-winner, no-object V171 receipt used by the historical regression. */
    private static void historicalVerifiedEmptyInventory(DataSource source, Intent intent, String attemptSha)
            throws SQLException {
        var original = attempt(intent, 0, attemptSha, 1, List.of());
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA_MANAGED_FILE_INVENTORY_V1".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(1).array());
        for (String value : List.of(original.fragmentSha256(), original.attemptSha256(), original.receiptSha256())) {
            digest.update(HexFormat.of().parseHex(value));
        }
        digest.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(original.inspectedRows())
                .putInt(0).array());
        String fingerprint = intent.entry().commitFingerprint();
        execute(source, """
                WITH inventory AS (
                    INSERT INTO managed_file_verified_write_inventories
                        (fingerprint,inventory_sha256,inspected_rows,object_count)
                    VALUES (?,?,?,0) RETURNING fingerprint)
                INSERT INTO managed_file_verified_attempts
                    (fingerprint,winner_ordinal,fragment_sha256,attempt_sha256,receipt_sha256,inspected_rows,object_count)
                SELECT fingerprint,?,?,?,?,?,0 FROM inventory
                """, fingerprint, HexFormat.of().formatHex(digest.digest()), original.inspectedRows(),
                original.winnerOrdinal(), original.fragmentSha256(), original.attemptSha256(),
                original.receiptSha256(), original.inspectedRows());
        assertThat(coverage(source, "write", fingerprint)).isEqualTo("COMPLETE");
    }

    /** Seeds the original V170/V171 redo columns; the current journal requires later schema fields. */
    private static Intent historicalIntent(DataSource source, String id, long base, String mode, byte[]... fragments)
            throws SQLException {
        var intent = createIntent(source, id, base, mode, fragments);
        var entry = intent.entry();
        execute(source, """
                INSERT INTO write_commit_journal(query_id,catalog_name,table_name,state,timestamp_ms,fragments,
                    write_mode,idempotency_key,owner_id,tenant_id,base_snapshot_id,commit_fingerprint,
                    owner_incarnation,execution_fencing_token,write_output_binding,principal,
                    deferred_authorization_scope)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, entry.queryId(), entry.catalogName(), entry.tableName(), entry.state().name(),
                entry.timestampMs(), entry.fragments().toArray(byte[][]::new), entry.writeMode(),
                entry.idempotencyKey(), entry.ownerId(), entry.tenantId(), entry.baseSnapshotId(),
                entry.commitFingerprint(), entry.ownerIncarnation(), entry.executionFencingToken(),
                entry.writeOutputBinding(), entry.principal(), entry.authorizationReceipt().authorizationScope());
        return intent;
    }

    private static Intent createIntent(DataSource source, String id, long base, String mode, byte[]... fragments) {
        var anchor = new JdbcExecutionAnchorStore(source).tryAcquire(id, "coordinator", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var name = new QualifiedTableName("files", "db", "records");
        var declaration = new WriteDeclarationSnapshot(name, A, B, false);
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(name, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        var winners = List.of(fragments);
        byte[] binding = {1, 2, 3};
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                id, TENANT, "files", "db.records", mode, base, binding, "principal", receipt, null), winners);
        var entry = new WriteCommitEntry(id, "files", "db.records", WriteCommitState.PENDING,
                System.currentTimeMillis(), winners, mode, fingerprint, TENANT, "principal", receipt, base,
                binding, fingerprint, anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), null, null, null);
        return new Intent(anchor, entry);
    }

    private static void publish(DataSource source, String incarnation, Intent intent, String tableId,
            long rows, String inherited) throws SQLException {
        var entry = intent.entry();
        long version = entry.baseSnapshotId() + 1;
        String fingerprint = entry.commitFingerprint();
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement("""
                    INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                        catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                        base_version,state,manifest_relative_path,published_version,schema_sha256,manifest_sha256,
                        manifest_size,naming_scheme,row_count,payload,intent_owner_id,intent_owner_incarnation,
                        intent_owner_token,inherited_membership)
                    VALUES (?,?,'files',?,1,'tenant','db','records',?,'/tmp/files/table.lance',1,?,?,'ACCEPTED',?,?,
                        decode(repeat('ab',32),'hex'),?,1024,'V2',?,decode('01','hex'),?,?,?,?)
                    """)) {
                int parameter = 1;
                statement.setString(parameter++, fingerprint);
                statement.setString(parameter++, entry.queryId());
                statement.setString(parameter++, incarnation);
                statement.setString(parameter++, tableId);
                statement.setLong(parameter++, version);
                statement.setLong(parameter++, entry.baseSnapshotId());
                statement.setString(parameter++, "_pangrova/prepared/" + fingerprint + ".manifest");
                statement.setLong(parameter++, version);
                statement.setBytes(parameter++, MANIFEST);
                statement.setLong(parameter++, rows);
                statement.setString(parameter++, entry.ownerId());
                statement.setString(parameter++, entry.ownerIncarnation());
                statement.setLong(parameter++, entry.executionFencingToken());
                statement.setString(parameter, inherited);
                statement.executeUpdate();
            }
            JdbcWriteCommitJournal.commitPublication(connection, entry,
                    new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED, version, MANIFEST));
            connection.commit();
        }
    }

    private static String coverage(DataSource source, String kind, String fingerprint) throws SQLException {
        String view = kind.equals("write") ? "managed_file_write_coverage" : "managed_file_snapshot_coverage";
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement("SELECT coverage FROM " + view + " WHERE fingerprint=?")) {
            statement.setString(1, fingerprint);
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                return result.getString(1);
            }
        }
    }

    private static List<String> roots(DataSource source, String fingerprint) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "SELECT content_sha256 FROM managed_file_snapshot_blob_roots WHERE fingerprint=? ORDER BY content_sha256")) {
            statement.setString(1, fingerprint);
            try (var result = statement.executeQuery()) {
                var values = new java.util.ArrayList<String>();
                while (result.next()) values.add(result.getString(1));
                return List.copyOf(values);
            }
        }
    }

    private record Intent(ExecutionAnchor owner, WriteCommitEntry entry) {}
}
