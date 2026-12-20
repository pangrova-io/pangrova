package org.pangrova.persistence.query.postgresql.transaction;

import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.persistence.query.api.enums.JournalAdmissionOutcome;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.common.cdc.CdcWatermarkPolicyJson;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.persistence.query.api.exception.JournalWriteException;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.commit.WriteCommitReceipt;
import org.pangrova.common.file.CopyFileCommitClaim;
import org.pangrova.common.file.CopyFilePublication;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.codec.authorization.OriginalCreateAuthorizationReceiptCodec;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * JDBC-backed write commit journal for crash-recovery idempotency.
 *
 * <p>All operations are synchronous and block until persisted, ensuring that
 * a crash between intent-record and commit-execute leaves a recoverable
 * PENDING entry in the database.</p>
 *
 * <p>Flyway owns the journal schema. Redo binds the exact Worker fragments
 * and canonical output bytes directly through PostgreSQL binary columns.</p>
 */
@ThreadSafe
public final class JdbcWriteCommitJournal implements WriteCommitJournal {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcWriteCommitJournal.class);
    private static final int NO_EXACT_PUBLICATION_INTENT = -2;

    private static final String SELECT_ADMISSION_RECEIPT =
            "SELECT state, commit_fingerprint FROM write_commit_receipts WHERE query_id = ?";

    private static final String INSERT_ENTRY =
            "WITH existing AS MATERIALIZED (" + SELECT_ADMISSION_RECEIPT + "), inserted AS ("
                    + "INSERT INTO write_commit_journal (query_id, catalog_name, table_name, state, "
                    + "timestamp_ms, fragments, write_mode, idempotency_key, owner_id, "
                    + "tenant_id, base_snapshot_id, commit_fingerprint, owner_incarnation, "
                    + "execution_fencing_token, write_output_binding, principal, deferred_authorization_scope, "
                    + "published_version, manifest_sha256, copy_claim_key, copy_load_generation, "
                    + "copy_claim_digest, copy_table_uuid, cdc_stream_id, cdc_source_epoch, cdc_offset_ranges, "
                    + "cdc_event_time_evidence, cdc_watermark_policy_evidence, cdc_source_provider, "
                    + "cdc_source_incarnation) "
                    + "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    + "?::jsonb, ?::jsonb, ?::jsonb, ?, ? "
                    + "WHERE NOT EXISTS (SELECT 1 FROM existing) "
                    + "ON CONFLICT (query_id) DO NOTHING RETURNING state, commit_fingerprint"
                    + ") SELECT state, commit_fingerprint FROM inserted UNION ALL "
                    + "SELECT state, commit_fingerprint FROM existing";

    private static final String UPDATE_STATE =
            "UPDATE write_commit_journal SET state = ?, timestamp_ms = ? "
                    + "WHERE query_id = ? AND state = 'PENDING' AND NOT EXISTS "
                    + "(SELECT 1 FROM execution_anchor WHERE execution_id=write_commit_journal.query_id)";

    // The CASE makes the wall-clock sample depend on obtaining the exact journal row lock.
    private static final String LOCK_OWNED_INTENT = """
            WITH owner AS MATERIALIZED (
                SELECT execution_id, expires_at
                FROM execution_anchor WHERE execution_id = ? AND fencing_token = ?
                FOR SHARE
            ), target AS MATERIALIZED (
                SELECT journal.query_id, journal.state, journal.publication_started
                FROM owner JOIN write_commit_journal journal ON journal.query_id = owner.execution_id
                WHERE journal.commit_fingerprint = ?
                FOR UPDATE OF journal
            ), authority AS MATERIALIZED (
                SELECT owner.execution_id
                FROM owner
                WHERE CASE WHEN (SELECT count(*) FROM target) <= 1
                    THEN owner.expires_at > clock_timestamp()
                    ELSE false END
            )
            """;
    private static final String RECORD_FENCED_OUTCOME = LOCK_OWNED_INTENT + """
            , transition AS (
                UPDATE write_commit_journal journal
                SET state = ?, timestamp_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint
                FROM target JOIN authority ON authority.execution_id = target.query_id
                WHERE journal.query_id = target.query_id AND target.state = 'PENDING'
                    AND (CAST(? AS boolean) OR journal.published_version IS NULL
                        AND journal.manifest_sha256 IS NULL)
                RETURNING journal.query_id
            )
            SELECT EXISTS (SELECT 1 FROM authority) AS current_owner,
                   EXISTS (SELECT 1 FROM transition)
                       OR EXISTS (SELECT 1 FROM target WHERE state = ?)
                       OR EXISTS (SELECT 1 FROM write_commit_receipts receipt
                           JOIN authority ON authority.execution_id = receipt.query_id
                           WHERE receipt.commit_fingerprint = ? AND receipt.state = ?) AS exact_outcome
            """;

    private static final String BEGIN_PUBLICATION = LOCK_OWNED_INTENT + """
            , transition AS (
                UPDATE write_commit_journal journal SET publication_started = true
                FROM target JOIN authority ON authority.execution_id = target.query_id
                WHERE journal.query_id = target.query_id AND target.state = 'PENDING'
                    AND NOT target.publication_started AND journal.published_version IS NULL
                    AND journal.manifest_sha256 IS NULL
                RETURNING journal.query_id
            )
            SELECT CASE
                WHEN NOT EXISTS (SELECT 1 FROM authority) THEN -1
                WHEN NOT EXISTS (SELECT 1 FROM target WHERE state = 'PENDING') THEN -2
                WHEN EXISTS (SELECT 1 FROM transition) THEN 1
                ELSE 0 END
            """;
    // Only the independently idempotent event-table operation can resume the exact original started intent.
    // The existing anchor and journal locks still require the current fencing token on every claim.
    private static final String CLAIM_REALTIME_EVENT_PUBLICATION = LOCK_OWNED_INTENT + """
            , transition AS (
                UPDATE write_commit_journal journal SET publication_started = true
                FROM target JOIN authority ON authority.execution_id = target.query_id
                WHERE journal.query_id = target.query_id AND target.state = 'PENDING'
                    AND journal.write_mode = 'CDC_EVENT_APPEND' AND journal.cdc_stream_id IS NOT NULL
                    AND journal.cdc_source_provider IS NOT NULL AND journal.cdc_source_incarnation IS NOT NULL
                    AND journal.published_version IS NULL AND journal.manifest_sha256 IS NULL
                RETURNING journal.query_id
            )
            SELECT CASE
                WHEN NOT EXISTS (SELECT 1 FROM authority) THEN -1
                WHEN EXISTS (SELECT 1 FROM transition) THEN 1
                ELSE -2 END
            """;
    private static final String ABORT_UNSTARTED_PUBLICATION = LOCK_OWNED_INTENT + """
            , transition AS (
                UPDATE write_commit_journal journal SET state = 'ABORTED', staging_drain_token = 0
                FROM target JOIN authority ON authority.execution_id = target.query_id
                WHERE journal.query_id = target.query_id AND target.state IN ('PENDING', 'ABORTED')
                    AND NOT target.publication_started AND journal.published_version IS NULL
                    AND journal.manifest_sha256 IS NULL AND journal.staging_drain_token IS NULL
                RETURNING journal.query_id
            )
            SELECT CASE
                WHEN NOT EXISTS (SELECT 1 FROM authority) THEN -1
                WHEN NOT EXISTS (SELECT 1 FROM target) THEN -2
                WHEN EXISTS (SELECT 1 FROM transition)
                    OR EXISTS (SELECT 1 FROM target WHERE state = 'ABORTED' AND NOT publication_started)
                    THEN 1
                ELSE 0 END
            """;
    private static final String RECORD_PUBLICATION =
            "UPDATE write_commit_journal SET published_version = ?, manifest_sha256 = ? "
                    + "WHERE query_id = ? AND commit_fingerprint = ? AND "
                    + "((state = 'PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL) "
                    + "OR (published_version = ? AND manifest_sha256 = ?))";

    private static final String SELECT_BY_QUERY_ID =
            "SELECT query_id, catalog_name, table_name, state, timestamp_ms, "
                    + "fragments, write_mode, idempotency_key, owner_id, "
                    + "tenant_id, base_snapshot_id, commit_fingerprint, owner_incarnation, "
                    + "execution_fencing_token, write_output_binding, principal, deferred_authorization_scope, "
                    + "published_version, manifest_sha256, copy_claim_key, copy_load_generation, "
                    + "copy_claim_digest, copy_table_uuid, cdc_stream_id, cdc_source_epoch, "
                    + "cdc_offset_ranges::text, cdc_event_time_evidence::text, cdc_watermark_policy_evidence::text, "
                    + "cdc_source_provider, cdc_source_incarnation "
                    + "FROM write_commit_journal WHERE query_id = ?";

    private static final String SELECT_PENDING_PREFIX =
            "SELECT query_id, catalog_name, table_name, state, timestamp_ms, "
                    + "fragments, write_mode, idempotency_key, owner_id, "
                    + "tenant_id, base_snapshot_id, commit_fingerprint, owner_incarnation, "
                    + "execution_fencing_token, write_output_binding, principal, deferred_authorization_scope, "
                    + "published_version, manifest_sha256, copy_claim_key, copy_load_generation, "
                    + "copy_claim_digest, copy_table_uuid, cdc_stream_id, cdc_source_epoch, "
                    + "cdc_offset_ranges::text, cdc_event_time_evidence::text, cdc_watermark_policy_evidence::text, "
                    + "cdc_source_provider, cdc_source_incarnation "
                    + "FROM write_commit_journal WHERE state = 'PENDING' AND query_id IN (";

    private static final String CDC_RECEIPTS = """
            SELECT query_id, commit_fingerprint, state, cdc_stream_id, cdc_source_epoch, cdc_offset_ranges::text,
                cdc_event_time_evidence::text, cdc_watermark_policy_evidence::text,
                cdc_source_provider, cdc_source_incarnation
            FROM write_commit_receipts
            WHERE tenant_id = ? AND cdc_stream_id = ? AND cdc_source_epoch = ? AND state IN ('PENDING', 'COMMITTED')
            """;
    // Endpoints and intervening rows share one MVCC snapshot. Global ordinals can have gaps for
    // rollbacks or other streams, so only membership within the fenced stream determines adjacency.
    private static final String CDC_HISTORY_SCOPE = """
            WITH commits AS NOT MATERIALIZED (
                SELECT query_id, commit_fingerprint, state, cdc_stream_id, cdc_source_epoch, cdc_commit_ordinal,
                    cdc_offset_ranges::text, cdc_event_time_evidence::text, cdc_watermark_policy_evidence::text,
                    cdc_source_provider, cdc_source_incarnation, write_mode, realtime_merge_base,
                    realtime_merge_predecessor, realtime_merge_rows, realtime_merge_stages, realtime_merge_bytes,
                    tenant_id, catalog_name, table_name, base_snapshot_id
                FROM write_commit_receipts
                WHERE tenant_id = ? AND cdc_stream_id = ? AND cdc_source_epoch = ? AND state = 'COMMITTED'
            )
            SELECT * FROM commits
            WHERE NOT EXISTS (SELECT 1 FROM commits WHERE cdc_commit_ordinal IS NULL)
            """;
    // V218 validates nonempty range evidence and V332 requires every decoded row to have a terminal receipt.
    // Include trailing control receipts for authorization and continuity. Missing proof must never be skipped.
    private static final String CDC_EVENT_HEAD = CDC_HISTORY_SCOPE + """
                AND cdc_commit_ordinal >= (
                    SELECT cdc_commit_ordinal FROM commits
                    WHERE cdc_source_provider IS NULL OR cdc_event_time_evidence IS NULL
                       OR EXISTS (SELECT 1 FROM jsonb_array_elements(cdc_event_time_evidence::jsonb->'ranges') r
                                  WHERE (r->>'decodedEnvelopes')::bigint IS DISTINCT FROM 0)
                    ORDER BY cdc_commit_ordinal DESC LIMIT 1)
            ORDER BY cdc_commit_ordinal ASC LIMIT ?
            """;
    // Keep every trailing control even when it has no joined publication. A changed head is
    // admissible only for the exact original commit named by its accepted generation plan.
    private static final String CDC_EVENT_PROGRESS = """
            SELECT c.*, active.published_version, active.row_count FROM (
            """ + CDC_EVENT_HEAD + """
            ) c LEFT JOIN LATERAL (
                SELECT p.published_version,p.row_count
                FROM managed_source_publications b
                JOIN managed_source_heads h
                    USING(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,table_id,
                          generation,dataset_uri)
                JOIN managed_source_publications p
                    USING(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,table_id,
                          generation,dataset_uri)
                LEFT JOIN managed_realtime_merge_plans m ON m.fingerprint=p.fingerprint
                WHERE b.fingerprint=c.realtime_merge_base AND b.state='ACCEPTED'
                  AND b.tenant_id=c.tenant_id AND b.catalog_name=c.catalog_name
                  AND b.schema_name||'.'||b.table_name=c.table_name AND b.published_version=c.base_snapshot_id
                  AND p.state='ACCEPTED' AND p.published_version=h.visible_version AND p.base_revision+1=h.revision
                  AND p.schema_sha256=h.schema_sha256 AND p.row_count=h.row_count AND p.payload=h.payload
                  AND ((p.published_version=2 AND p.realtime_initialization AND p.row_count=0)
                    OR (p.published_version=3 AND p.base_version=2 AND NOT p.realtime_initialization
                        AND p.payload=m.target_payload AND p.row_count>0))
                  AND (p.fingerprint=b.fingerprint OR (p.inherited_membership=b.fingerprint
                    AND p.base_version=b.published_version AND m.commit_fingerprint=c.commit_fingerprint))
            ) active ON true ORDER BY c.cdc_commit_ordinal
            """;
    private static final String CDC_HISTORY = CDC_HISTORY_SCOPE + """
                AND (?::text IS NULL OR cdc_commit_ordinal >=
                     (SELECT cdc_commit_ordinal FROM commits WHERE query_id = ?))
                AND cdc_commit_ordinal <= (SELECT cdc_commit_ordinal FROM commits WHERE query_id = ?)
            ORDER BY cdc_commit_ordinal ASC LIMIT ?
            """;
    private static final String CHECKPOINT_ORDER = """
            ORDER BY (state = 'PENDING') DESC, cdc_commit_ordinal DESC NULLS LAST,
                     cdc_checkpoint_timestamp_ms DESC, query_id DESC LIMIT 1
            """;

    /** Predicate shared by journal and execution retirement for the write row aliased as w. */
    public static final String ACKNOWLEDGED_WRITE = """
            w.state = 'COMMITTED' AND w.deferred_work_acknowledged
            AND NOT EXISTS (SELECT 1 FROM index_commit_log e
                            WHERE e.commit_fingerprint = w.commit_fingerprint AND NOT e.processed)
            AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects s
                            WHERE s.fingerprint = w.commit_fingerprint
                              AND s.state IN ('STARTED','ACKNOWLEDGED'))
            """;
    public static final String RETIRABLE_WRITE = ACKNOWLEDGED_WRITE + """
              AND NOT EXISTS (SELECT 1 FROM query_evidence_retention h WHERE h.execution_id = w.query_id)
              AND NOT EXISTS (
                  SELECT 1 FROM execution_anchor a WHERE a.execution_id = w.query_id
                  AND EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id = w.query_id)
                  AND NOT EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id = w.query_id
                                  AND q.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
              )
            """;
    private static final String DELETE_ENTRY =
            "DELETE FROM write_commit_journal w WHERE w.query_id = ? AND " + RETIRABLE_WRITE;

    private static final String COPY_PUBLICATION_COLUMNS =
            "claim_digest, execution_id, tenant_id, table_uuid, commit_fingerprint, snapshot_id";
    private static final String SELECT_COPY_PUBLICATION = "SELECT " + COPY_PUBLICATION_COLUMNS
            + " FROM copy_file_publications WHERE claim_key=? AND load_generation=?";
    private static final String INSERT_COPY_PUBLICATION = "WITH existing AS MATERIALIZED (" + SELECT_COPY_PUBLICATION
            + "), inserted AS ("
            + "INSERT INTO copy_file_publications (claim_key, load_generation, " + COPY_PUBLICATION_COLUMNS + ") "
            + "SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM existing) "
            + "ON CONFLICT (claim_key, load_generation) DO NOTHING RETURNING " + COPY_PUBLICATION_COLUMNS
            + ") SELECT * FROM inserted UNION ALL SELECT * FROM existing";

    private final DataSource dataSource;

    public JdbcWriteCommitJournal(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        validateSchema();
        LOG.info("event=write_commit_journal_started type=JDBC");
    }

    private void validateSchema() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     SELECT_BY_QUERY_ID + " AND staging_drain_token IS NULL AND FALSE")) {
            statement.setString(1, "");
            try (ResultSet ignored = statement.executeQuery()) {
                // Validate the canonical required columns; never create a parallel schema.
            }
        } catch (SQLException failure) {
            throw new JournalWriteException(
                    "Write journal schema is unavailable; initialize the canonical schema first",
                    failure, JournalAdmissionOutcome.REJECTED_BEFORE_TRANSFER);
        }
    }

    @Override
    public WriteCommitState recordIntent(WriteCommitEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        if (OriginalCreateAuthorizationReceiptCodec.MODE.equals(entry.writeMode())) {
            throw new IllegalArgumentException("Original CREATE needs its dedicated admitted transaction");
        }
        requireSynchronousWrite(entry);
        if (entry.state() != WriteCommitState.PENDING) {
            throw new IllegalArgumentException("Only PENDING write intents may be recorded");
        }
        if (!DeferredAuthorizationScopeCodec.decodeWriteReceipt(
                entry.authorizationReceipt().authorizationScope()).equals(entry.authorizationReceipt())) {
            throw new IllegalArgumentException("Write receipt declaration differs from its canonical scope");
        }
        try (Connection conn = dataSource.getConnection()) {
            return recordIntent(conn, entry);
        } catch (SQLException e) {
            LOG.error("event=write_commit_intent_failed queryId={} error={}",
                    entry.queryId(), e.getMessage(), e);
            throw new JournalWriteException(
                    "Failed to record write commit intent for queryId=" + entry.queryId(), e,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    /** The already fenced CREATE owner records its original intent on the namespace/seed preparation transaction. */
    public static WriteCommitState recordOriginalCreateIntent(Connection connection, WriteCommitEntry entry)
            throws SQLException {
        requireOriginalCreate(entry);
        if (entry.state() != WriteCommitState.PENDING || connection.getAutoCommit()) {
            throw new IllegalArgumentException("Original CREATE requires a pending transactional intent");
        }
        return recordIntent(connection, entry);
    }

    private static void requireOriginalCreate(WriteCommitEntry entry) {
        var target = entry.authorizationReceipt().declaration().table();
        if (!entry.catalogName().equals(target.catalog())
                || !entry.tableName().equals(target.schema() + "." + target.table())
                || !OriginalCreateAuthorizationReceiptCodec.MODE.equals(entry.writeMode())
                || entry.baseSnapshotId() != -1 || entry.copyFile() != null || entry.cdcSource() != null
                || entry.publication() != null || !entry.fragments().isEmpty() || entry.executionFencingToken() <= 0
                || !OriginalCreateAuthorizationReceiptCodec.decode(entry.authorizationReceipt().authorizationScope())
                        .receipt().equals(entry.authorizationReceipt())) {
            throw new IllegalArgumentException("Expected exact original ordinary CREATE intent");
        }
    }

    private static WriteCommitState recordIntent(Connection conn, WriteCommitEntry entry) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_ENTRY)) {
            int parameter = 1;
            ps.setString(parameter++, entry.queryId()); // exact compact identity lookup
            ps.setString(parameter++, entry.queryId()); // redo INSERT
            ps.setString(parameter++, entry.catalogName());
            ps.setString(parameter++, entry.tableName());
            ps.setString(parameter++, entry.state().name());
            ps.setLong(parameter++, entry.timestampMs());
            ps.setObject(parameter++, entry.fragments().toArray(byte[][]::new));
            ps.setString(parameter++, entry.writeMode());
            ps.setString(parameter++, entry.idempotencyKey());
            ps.setString(parameter++, entry.ownerId());
            ps.setString(parameter++, entry.tenantId());
            ps.setLong(parameter++, entry.baseSnapshotId());
            ps.setString(parameter++, entry.commitFingerprint());
            ps.setString(parameter++, entry.ownerIncarnation());
            ps.setLong(parameter++, entry.executionFencingToken());
            ps.setBytes(parameter++, entry.writeOutputBinding());
            ps.setString(parameter++, entry.principal());
            ps.setBytes(parameter++, entry.authorizationReceipt().authorizationScope());
            if (entry.publication() == null) {
                ps.setNull(parameter++, java.sql.Types.BIGINT);
                ps.setNull(parameter++, java.sql.Types.BINARY);
            } else {
                ps.setLong(parameter++, entry.publication().publishedVersion());
                ps.setBytes(parameter++, entry.publication().manifestSha256());
            }
            CopyFileCommitClaim copyFile = entry.copyFile();
            if (copyFile == null) {
                ps.setNull(parameter++, java.sql.Types.CHAR);
                ps.setNull(parameter++, java.sql.Types.BIGINT);
                ps.setNull(parameter++, java.sql.Types.CHAR);
                ps.setNull(parameter++, java.sql.Types.OTHER);
            } else {
                ps.setString(parameter++, copyFile.fileKey());
                ps.setLong(parameter++, copyFile.loadGeneration());
                ps.setString(parameter++, copyFile.claimDigest());
                ps.setObject(parameter++, UUID.fromString(copyFile.tableUuid()));
            }
            CdcSourceCommitIdentity cdcSource = entry.cdcSource();
            if (cdcSource == null) {
                ps.setNull(parameter++, java.sql.Types.VARCHAR);
                ps.setNull(parameter++, java.sql.Types.VARCHAR);
                ps.setNull(parameter++, java.sql.Types.OTHER);
                ps.setNull(parameter++, java.sql.Types.OTHER);
                ps.setNull(parameter++, java.sql.Types.OTHER);
                ps.setNull(parameter++, java.sql.Types.VARCHAR);
                ps.setNull(parameter, java.sql.Types.VARCHAR);
            } else {
                ps.setString(parameter++, cdcSource.streamId());
                ps.setString(parameter++, cdcSource.sourceEpoch());
                ps.setString(parameter++, CdcSourceJson.encodeRanges(cdcSource));
                if (cdcSource.eventTimeEvidence().isEmpty()) {
                    ps.setNull(parameter++, java.sql.Types.OTHER);
                } else {
                    ps.setString(parameter++,
                            CdcSourceJson.encodeEvidence(cdcSource.eventTimeEvidence().orElseThrow()));
                }
                if (cdcSource.watermarkPolicy().isEmpty()) {
                    ps.setNull(parameter++, java.sql.Types.OTHER);
                } else {
                    ps.setString(parameter++, CdcWatermarkPolicyJson.encode(cdcSource.watermarkPolicy().orElseThrow()));
                }
                if (cdcSource.physicalSource().isEmpty()) {
                    ps.setNull(parameter++, java.sql.Types.VARCHAR);
                    ps.setNull(parameter, java.sql.Types.VARCHAR);
                } else {
                    var physical = cdcSource.physicalSource().orElseThrow();
                    ps.setString(parameter++, physical.provider());
                    ps.setString(parameter, physical.incarnation());
                }
            }
            WriteCommitState state = admitIntent(conn, ps, entry);
            LOG.info("event=write_commit_intent_resolved queryId={} catalog={} table={} state={}",
                    entry.queryId(), entry.catalogName(), entry.tableName(), state);
            return state;
        }
    }

    @Override
    public void recordCopyFilePublication(WriteCommitEntry entry, CopyFilePublication publication) {
        Objects.requireNonNull(entry, "entry must not be null");
        Objects.requireNonNull(publication, "publication must not be null");
        if (entry.copyFile() == null || !entry.copyFile().equals(publication.binding())
                || !entry.queryId().equals(publication.executionId())
                || !entry.commitFingerprint().equals(publication.commitFingerprint())) {
            throw new IllegalArgumentException("COPY publication differs from its exact write intent");
        }
        try (Connection connection = dataSource.getConnection()) {
            // An existing immutable proof skips the INSERT trigger, even after redo retirement.
            try (PreparedStatement insert = connection.prepareStatement(INSERT_COPY_PUBLICATION)) {
                int parameter = 1;
                insert.setString(parameter++, publication.binding().fileKey());
                insert.setLong(parameter++, publication.binding().loadGeneration());
                insert.setString(parameter++, publication.binding().fileKey());
                insert.setLong(parameter++, publication.binding().loadGeneration());
                insert.setString(parameter++, publication.binding().claimDigest());
                insert.setString(parameter++, publication.executionId());
                insert.setString(parameter++, entry.tenantId());
                insert.setObject(parameter++, UUID.fromString(publication.binding().tableUuid()));
                insert.setString(parameter++, publication.commitFingerprint());
                insert.setLong(parameter, publication.snapshotId());
                try (ResultSet result = insert.executeQuery()) {
                    if (result.next()) {
                        requireSamePublication(copyPublicationFromRow(entry, result), publication);
                        return;
                    }
                }
            }
            // ON CONFLICT can detect a concurrent insert outside the first statement's snapshot.
            requireSamePublication(readCopyPublication(connection, entry).orElseThrow(() ->
                    new IllegalStateException("COPY publication disappeared during concurrent replay")), publication);
        } catch (SQLException failure) {
            // A concurrent winner may publish and retire the journal between our
            // initial snapshot and the guarded INSERT. Only its exact immutable
            // proof makes that SQL failure an idempotent success.
            Optional<CopyFilePublication> recorded = findCopyFilePublication(entry);
            if (recorded.isPresent()) {
                requireSamePublication(recorded.orElseThrow(), publication);
                return;
            }
            throw new JournalWriteException("Cannot persist exact COPY file publication", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public Optional<CopyFilePublication> findCopyFilePublication(WriteCommitEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        Objects.requireNonNull(entry.copyFile(), "COPY binding is required");
        try (Connection connection = dataSource.getConnection()) {
            return readCopyPublication(connection, entry);
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot inspect durable COPY file publication", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    private static Optional<CopyFilePublication> readCopyPublication(
            Connection connection, WriteCommitEntry entry) throws SQLException {
        CopyFileCommitClaim binding = entry.copyFile();
        try (PreparedStatement statement = connection.prepareStatement(SELECT_COPY_PUBLICATION)) {
            statement.setString(1, binding.fileKey());
            statement.setLong(2, binding.loadGeneration());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(copyPublicationFromRow(entry, result));
            }
        }
    }

    private static CopyFilePublication copyPublicationFromRow(WriteCommitEntry entry, ResultSet result)
            throws SQLException {
        CopyFileCommitClaim binding = entry.copyFile();
        long snapshot = result.getLong("snapshot_id");
        if (!binding.claimDigest().equals(result.getString("claim_digest"))
                || !entry.queryId().equals(result.getString("execution_id"))
                || !entry.tenantId().equals(result.getString("tenant_id"))
                || !binding.tableUuid().equals(result.getObject("table_uuid", UUID.class).toString())
                || !entry.commitFingerprint().equals(result.getString("commit_fingerprint"))
                || snapshot <= 0) {
            throw new IllegalStateException("COPY file publication conflicts with immutable intent");
        }
        return new CopyFilePublication(binding, entry.queryId(), entry.commitFingerprint(), snapshot);
    }

    private static void requireSamePublication(CopyFilePublication recorded, CopyFilePublication expected) {
        if (!recorded.equals(expected)) {
            throw new IllegalStateException("COPY file publication conflicts with immutable proof");
        }
    }

    @Override
    public void recordPublication(String queryId, String fingerprint, NativeWriteFinalization publication) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(fingerprint, "fingerprint must not be null");
        Objects.requireNonNull(publication, "publication must not be null");
        if (publication.outcome() != NativeWriteCommitOutcome.COMMITTED) {
            throw new IllegalArgumentException("Only confirmed publication may be recorded");
        }
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(RECORD_PUBLICATION)) {
            statement.setLong(1, publication.publishedVersion());
            statement.setBytes(2, publication.manifestSha256());
            statement.setString(3, queryId);
            statement.setString(4, fingerprint);
            statement.setLong(5, publication.publishedVersion());
            statement.setBytes(6, publication.manifestSha256());
            if (statement.executeUpdate() != 1) {
                throw new JournalWriteException("Publication conflicts with write intent for queryId=" + queryId,
                        new IllegalStateException("Missing intent, different fingerprint or publication"),
                        JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Failed to persist publication for queryId=" + queryId, failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public boolean requiresPublication(WriteCommitEntry intent) {
        Objects.requireNonNull(intent, "intent");
        try (var connection = dataSource.getConnection(); var query = connection.prepareStatement(
                "SELECT tenant_id,requesting_principal,candidate_catalog,candidate_schema,candidate_table "
                        + "FROM materialization.attempts WHERE execution_anchor=?")) {
            query.setString(1, intent.queryId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return false;
                String candidate = rows.getString("candidate_catalog") + "."
                        + rows.getString("candidate_schema") + "." + rows.getString("candidate_table");
                if (!intent.tenantId().equals(rows.getString("tenant_id"))
                        || !intent.principal().equals(rows.getString("requesting_principal"))
                        || !(intent.catalogName() + "." + intent.tableName()).equals(candidate)) {
                    throw new IllegalStateException("Write intent differs from its durable publication consumer");
                }
                return true;
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot inspect required write publication", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public void markCommitted(String queryId) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(UPDATE_STATE)) {
            ps.setString(1, WriteCommitState.COMMITTED.name());
            ps.setLong(2, System.currentTimeMillis());
            ps.setString(3, queryId);
            int updated = ps.executeUpdate();
            if (updated == 0) {
                requireCommittedEntry(conn, queryId);
            } else {
                LOG.info("event=write_commit_marked_committed queryId={}", queryId);
            }
        } catch (SQLException e) {
            LOG.error("event=write_commit_mark_failed queryId={} error={}",
                    queryId, e.getMessage(), e);
            throw new JournalWriteException(
                    "Failed to mark write commit as COMMITTED for queryId=" + queryId, e,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public boolean recordTerminalOutcome(WriteCommitEntry intent, long token, WriteCommitState outcome) {
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(outcome, "outcome");
        if (outcome == WriteCommitState.PENDING || token <= 0) {
            throw new IllegalArgumentException("Durable finalization requires a terminal outcome and execution token");
        }
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement(RECORD_FENCED_OUTCOME)) {
            statement.setString(1, intent.queryId());
            statement.setLong(2, token);
            statement.setString(3, intent.commitFingerprint());
            statement.setString(4, outcome.name());
            statement.setBoolean(5, outcome == WriteCommitState.COMMITTED);
            statement.setString(6, outcome.name());
            statement.setString(7, intent.commitFingerprint());
            statement.setString(8, outcome.name());
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Missing write outcome result: " + intent.queryId());
                }
                if (!result.getBoolean("current_owner")) {
                    return false;
                }
                if (!result.getBoolean("exact_outcome")) {
                    throw new IllegalStateException("Conflicting terminal write outcome: " + intent.queryId());
                }
                return true;
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot persist fenced write outcome: " + intent.queryId(), failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public boolean tryBeginPublication(WriteCommitEntry intent, long fencingToken) {
        return applyPublicationGate(BEGIN_PUBLICATION, intent, fencingToken);
    }

    @Override
    public boolean claimRealtimeEventPublication(WriteCommitEntry intent, long fencingToken) {
        if (intent.state() != WriteCommitState.PENDING || intent.cdcSource() == null
                || intent.cdcSource().physicalSource().isEmpty() || intent.copyFile() != null
                || !org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle.MODE.equals(intent.writeMode())) {
            throw new IllegalArgumentException("Realtime publication needs the original pending event intent");
        }
        return applyPublicationGate(CLAIM_REALTIME_EVENT_PUBLICATION, intent, fencingToken);
    }

    @Override
    public boolean abortBeforePublication(WriteCommitEntry intent, long fencingToken) {
        return applyPublicationGate(ABORT_UNSTARTED_PUBLICATION, intent, fencingToken);
    }

    private boolean applyPublicationGate(String sql, WriteCommitEntry intent, long token) {
        Objects.requireNonNull(intent, "intent");
        if (token <= 0) {
            throw new IllegalArgumentException("Durable external publication requires an execution token");
        }
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, intent.queryId());
            statement.setLong(2, token);
            statement.setString(3, intent.commitFingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SQLException("Missing external publication gate result");
                return switch (result.getInt(1)) {
                    case 1 -> true;
                    case 0 -> false;
                    case -1 -> throw new IllegalStateException("Lost execution anchor for write " + intent.queryId());
                    case NO_EXACT_PUBLICATION_INTENT -> throw new IllegalStateException(
                        "Write publication gate has no exact intent " + intent.queryId());
                    default -> throw new SQLException("Unknown external publication gate result");
                };
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot persist external publication gate: " + intent.queryId(), failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    /**
     * Existing query owner transaction: a durable failed/cancelled terminal with no original task
     * issuance, pending write or compact write receipt. The caller holds its exact execution lock
     * and current authenticated local owner drain; absence alone is never a terminal proof.
     */
    public static boolean originalWriteNeverIssued(Connection connection,
            org.pangrova.execution.api.ownership.ExecutionAnchor expected) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Original proof requires a transaction");
        try (var statement = connection.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM query_state_journal WHERE query_id=? AND coordinator_id=?
                    AND state IN ('FAILED','CANCELLED') AND terminal_outcome IS NOT NULL)
                    AND NOT EXISTS (SELECT 1 FROM task_state_journal WHERE query_id=?)
                    AND NOT EXISTS (SELECT 1 FROM write_commit_journal WHERE query_id=?)
                    AND NOT EXISTS (SELECT 1 FROM write_commit_receipts WHERE query_id=?)
                """)) {
            statement.setString(1, expected.executionId());
            statement.setString(2, expected.ownerId());
            statement.setString(3, expected.executionId());
            statement.setString(4, expected.executionId());
            statement.setString(5, expected.executionId());
            try (var row = statement.executeQuery()) {
                return row.next() && row.getBoolean(1);
            }
        }
    }

    /** Locks and decodes the real redo intent on the source catalog's publication connection. */
    public static WriteCommitEntry lockIntent(Connection connection, String queryId) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Intent lock requires a transaction");
        try (var statement = connection.prepareStatement(SELECT_BY_QUERY_ID + " FOR UPDATE")) {
            statement.setString(1, Objects.requireNonNull(queryId, "queryId"));
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Publication requires a durable write intent");
                return readEntry(result);
            }
        }
    }

    /** Marks publication inside the transaction that enrolls the exact ordinary source reservation. */
    public static void markOrdinarySourcePublication(Connection connection, WriteCommitEntry intent,
            long currentToken) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalStateException("Expected a source reservation transaction");
        try (var claim = connection.prepareStatement(LOCK_OWNED_INTENT + """
                UPDATE write_commit_journal j SET publication_started=true
                FROM target JOIN authority ON authority.execution_id=target.query_id
                WHERE j.query_id=target.query_id AND target.state='PENDING' AND j.write_mode=?
                  AND j.base_snapshot_id=?
                  AND (j.write_mode IN ('INSERT','OVERWRITE') OR (j.write_mode IN ('UPDATE','MERGE')
                      AND j.base_snapshot_id>0 AND j.copy_claim_key IS NULL AND j.cdc_stream_id IS NULL))
                  AND j.published_version IS NULL AND j.manifest_sha256 IS NULL
                """)) {
            claim.setString(1, intent.queryId());
            claim.setLong(2, currentToken);
            claim.setString(3, intent.commitFingerprint());
            claim.setString(4, intent.writeMode());
            claim.setLong(5, intent.baseSnapshotId());
            if (claim.executeUpdate() != 1) {
                throw new IllegalStateException("Ordinary source reservation lost its original pending write intent");
            }
        }
    }

    /** Accepts the exact immutable source publication in the same transaction as the actual catalog head. */
    public static void commitPublication(Connection connection, WriteCommitEntry intent,
            NativeWriteFinalization publication) throws SQLException {
        if (connection.getAutoCommit() || publication.outcome() != NativeWriteCommitOutcome.COMMITTED) {
            throw new IllegalArgumentException("Source journal commit requires confirmed transactional publication");
        }
        try (var statement = connection.prepareStatement(
                "UPDATE write_commit_journal SET state='COMMITTED',published_version=?,manifest_sha256=? "
                        + "WHERE query_id=? AND commit_fingerprint=? AND state IN ('PENDING','COMMITTED') "
                        + "AND ((state = 'PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL) "
                        + "OR (published_version=? AND manifest_sha256=?))")) {
            statement.setLong(1, publication.publishedVersion());
            statement.setBytes(2, publication.manifestSha256());
            statement.setString(3, intent.queryId());
            statement.setString(4, intent.commitFingerprint());
            statement.setLong(5, publication.publishedVersion());
            statement.setBytes(6, publication.manifestSha256());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Source publication conflicts with intent");
            }
        }
    }

    /** The verified empty SDK metadata pointer and original CREATE receipt become visible in one transaction. */
    public static void commitOriginalCreate(Connection connection, WriteCommitEntry intent) throws SQLException {
        requireOriginalCreate(intent);
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Original CREATE must join its owner");
        try (var statement = connection.prepareStatement("""
                UPDATE write_commit_journal SET state='COMMITTED',publication_started=TRUE
                 WHERE query_id=? AND commit_fingerprint=? AND write_mode='CREATE_TABLE' AND base_snapshot_id=-1
                   AND state='PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL
                   AND copy_claim_key IS NULL AND cdc_stream_id IS NULL
                """)) {
            statement.setString(1, intent.queryId());
            statement.setString(2, intent.commitFingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Original CREATE completion conflicts with its exact intent");
            }
        }
    }

    /** Complete an already proved original empty CDC range on the same fenced catalog transaction. */
    public static void commitOriginalCdcNoChange(Connection connection, WriteCommitEntry intent) throws SQLException {
        if (connection.getAutoCommit() || intent.cdcSource() == null || intent.cdcSource().ranges().size() != 1
                || intent.cdcSource().physicalSource().isEmpty() || intent.copyFile() != null
                || !java.util.List.of("INSERT", "MERGE").contains(intent.writeMode()) || intent.baseSnapshotId() <= 0) {
            throw new IllegalArgumentException("Original empty CDC completion requires its exact fenced range");
        }
        try (var statement = connection.prepareStatement("""
                UPDATE write_commit_journal SET state='COMMITTED'
                WHERE query_id=? AND commit_fingerprint=? AND state IN ('PENDING','COMMITTED')
                  AND NOT publication_started AND published_version IS NULL AND manifest_sha256 IS NULL
                """)) {
            statement.setString(1, intent.queryId());
            statement.setString(2, intent.commitFingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Original empty CDC completion conflicts with its journal");
            }
        }
    }

    /** Complete an already proved original zero-row APPEND on the same fenced catalog transaction. */
    public static void commitOriginalAppendNoChange(Connection connection, WriteCommitEntry intent)
            throws SQLException {
        if (connection.getAutoCommit() || intent.cdcSource() != null || intent.copyFile() != null
                || !"INSERT".equals(intent.writeMode()) || intent.baseSnapshotId() < -1
                || intent.fragments().isEmpty()) {
            throw new IllegalArgumentException("Original empty APPEND requires its exact fenced ordinary intent");
        }
        try (var statement = connection.prepareStatement("""
                UPDATE write_commit_journal SET state='COMMITTED'
                WHERE query_id=? AND commit_fingerprint=? AND state IN ('PENDING','COMMITTED')
                  AND NOT publication_started AND published_version IS NULL AND manifest_sha256 IS NULL
                """)) {
            statement.setString(1, intent.queryId());
            statement.setString(2, intent.commitFingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Original empty APPEND completion conflicts with its journal");
            }
        }
    }

    /** Retains an exact unpublished abort barrier on the caller's already fenced transaction. */
    public static void abortIntent(Connection connection, WriteCommitEntry intent) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Source abort requires a transaction");
        try (var statement = connection.prepareStatement(
                "UPDATE write_commit_journal SET state='ABORTED' WHERE query_id=? AND commit_fingerprint=? "
                        + "AND state IN ('PENDING','ABORTED') AND published_version IS NULL AND "
                            + "manifest_sha256 IS NULL")) {
            statement.setString(1, intent.queryId());
            statement.setString(2, intent.commitFingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Published source intent cannot be aborted");
            }
        }
    }

    @Override
    public boolean isCommitted(String queryId) {
        Objects.requireNonNull(queryId, "queryId");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT 1 FROM write_commit_receipts WHERE query_id=? AND state='COMMITTED'")) {
            statement.setString(1, queryId);
            try (var row = statement.executeQuery()) {
                return row.next();
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve committed write state", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public Optional<WriteCommitReceipt> getReceipt(String queryId) {
        Objects.requireNonNull(queryId, "queryId");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT * FROM write_commit_receipts WHERE query_id=? AND state IN ('COMMITTED','ABORTED')")) {
            statement.setString(1, queryId);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                return Optional.of(new WriteCommitReceipt(queryId, row.getString("tenant_id"),
                        row.getString("catalog_name"), row.getString("table_name"), row.getString("write_mode"),
                        row.getLong("base_snapshot_id"), row.getString("commit_fingerprint"),
                        WriteCommitState.valueOf(row.getString("state")), row.getLong("finalized_at_ms"),
                        row.getBoolean("copy_write"), row.getBoolean("cdc_write"),
                        readCdcSource(row), readPublication(row)));
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve terminal write receipt", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public Optional<WriteCommitEntry> getEntry(String queryId) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SELECT_BY_QUERY_ID)) {
            ps.setString(1, queryId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(readEntry(rs));
                }
            }
        } catch (SQLException e) {
            LOG.error("event=write_commit_lookup_failed queryId={} error={}",
                    queryId, e.getMessage(), e);
            throw new JournalWriteException(
                    "Failed to look up write commit entry for queryId=" + queryId, e,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
        return Optional.empty();
    }

    @Override
    public Optional<CdcWriteCheckpoint> findCdcCheckpoint(String tenantId, String streamId, String sourceEpoch) {
        return checkpoint(tenantId, streamId, sourceEpoch, CDC_RECEIPTS + CHECKPOINT_ORDER);
    }

    @Override
    public Optional<CdcWriteCheckpoint> findCommittedCdcCheckpoint(
            String tenantId, String streamId, String sourceEpoch) {
        return checkpoint(tenantId, streamId, sourceEpoch,
                CDC_RECEIPTS + "AND state = 'COMMITTED' AND cdc_commit_ordinal IS NOT NULL " + CHECKPOINT_ORDER);
    }

    @Override
    public Optional<CdcEventProgress> committedCdcEventProgress(String tenantId, String streamId, String sourceEpoch) {
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement(CDC_EVENT_PROGRESS)) {
            bindEventHead(statement, tenantId, streamId, sourceEpoch);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || rows.getObject("published_version") == null) return Optional.empty();
                long source = rows.getLong("base_snapshot_id");
                long committed = rows.getLong("realtime_merge_rows");
                long stages = rows.getLong("realtime_merge_stages");
                long bytes = rows.getLong("realtime_merge_bytes");
                long base = rows.getLong("published_version");
                long baseRows = rows.getLong("row_count");
                return Optional.of(new CdcEventProgress(readHistoryFromFirst(rows), source,
                        committed, stages, bytes, base, baseRows));
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve the committed event progress", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    private static void bindEventHead(PreparedStatement statement, String tenantId, String streamId,
            String sourceEpoch) throws SQLException {
        statement.setString(1, tenantId);
        statement.setString(2, streamId);
        statement.setString(3, sourceEpoch);
        statement.setInt(4, MAX_CDC_HISTORY_BATCHES + 1);
    }

    @Override
    public List<CdcWriteCheckpoint> committedCdcEventHead(String tenantId, String streamId, String sourceEpoch) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(CDC_EVENT_HEAD)) {
            bindEventHead(statement, tenantId, streamId, sourceEpoch);
            return readHistory(statement);
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve the committed event head", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public List<CdcWriteCheckpoint> committedCdcRange(String tenantId, String streamId, String sourceEpoch,
            Optional<String> firstExecutionId, String lastExecutionId) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(CDC_HISTORY)) {
            statement.setString(1, tenantId);
            statement.setString(2, streamId);
            statement.setString(3, sourceEpoch);
            statement.setString(4, firstExecutionId.orElse(null));
            statement.setString(5, firstExecutionId.orElse(null));
            statement.setString(6, lastExecutionId);
            statement.setInt(7, MAX_CDC_HISTORY_BATCHES + 1);
            return readHistory(statement);
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve the committed CDC history range", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    private static List<CdcWriteCheckpoint> readHistory(java.sql.PreparedStatement statement) throws SQLException {
        try (var rows = statement.executeQuery()) {
            return rows.next() ? readHistoryFromFirst(rows) : List.of();
        }
    }

    private static List<CdcWriteCheckpoint> readHistoryFromFirst(ResultSet rows) throws SQLException {
        var result = new ArrayList<CdcWriteCheckpoint>();
        String previousData = null;
        String base = null;
        do {
            if (result.size() == MAX_CDC_HISTORY_BATCHES) {
                throw new IllegalArgumentException("CDC history range exceeds its batch bound");
            }
            var checkpoint = readCheckpoint(rows);
            // An explicit interval may start mid-prefix. Every later data receipt must
            // extend the same accepted publication, even across control-only commits.
            if ("CDC_EVENT_APPEND".equals(rows.getString("write_mode")) && !checkpoint.provenEmptyEvents()) {
                String current = rows.getString("realtime_merge_base");
                long decoded = checkpoint.cdcSource().eventTimeEvidence().orElseThrow().ranges().stream()
                        .mapToLong(range -> range.decodedEnvelopes()).reduce(0L, Math::addExact);
                if (current == null || rows.getLong("realtime_merge_rows") != decoded
                        || previousData != null && (!current.equals(base)
                        || !previousData.equals(rows.getString("realtime_merge_predecessor")))) {
                    throw new IllegalStateException(
                            "Retained event interval has no complete original merge prefix");
                }
                previousData = checkpoint.commitFingerprint();
                base = current;
            }
            result.add(checkpoint);
        } while (rows.next());
        return List.copyOf(result);
    }

    private static CdcWriteCheckpoint readCheckpoint(ResultSet row) throws SQLException {
        return new CdcWriteCheckpoint(row.getString("query_id"), row.getString("commit_fingerprint"),
                WriteCommitState.valueOf(row.getString("state")), readCdcSource(row));
    }

    private Optional<CdcWriteCheckpoint> checkpoint(String tenantId, String streamId, String sourceEpoch,
            String statementSql) {
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement(statementSql)) {
            statement.setString(1, tenantId);
            statement.setString(2, streamId);
            statement.setString(3, sourceEpoch);
            try (var result = statement.executeQuery()) {
                return result.next() ? Optional.of(readCheckpoint(result)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve the durable CDC checkpoint", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public Optional<WriteCommitEntry> findByFingerprint(String fingerprint) {
        Objects.requireNonNull(fingerprint, "fingerprint");
        String sql = SELECT_BY_QUERY_ID.replace("WHERE query_id = ?", "WHERE commit_fingerprint = ?");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, fingerprint);
            try (var result = statement.executeQuery()) {
                return result.next() ? Optional.of(readEntry(result)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot resolve immutable write event authority", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public boolean isDeferredWorkAcknowledged(String fingerprint) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT deferred_work_acknowledged FROM write_commit_journal "
                        + "WHERE commit_fingerprint=? AND state='COMMITTED'")) {
            statement.setString(1, Objects.requireNonNull(fingerprint, "fingerprint"));
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Deferred status requires its exact COMMITTED write anchor");
                }
                return result.getBoolean(1);
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot read deferred work acknowledgement", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    private static boolean requireSynchronousWrite(WriteCommitEntry entry) {
        boolean synchronous = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .requireCompletedSynchronousWriteIfPresent(entry.authorizationReceipt(), entry.queryId(),
                        entry.fragments());
        if (synchronous && (!"INSERT".equals(entry.writeMode()) || entry.copyFile() != null
                || entry.cdcSource() != null)) {
            throw new IllegalArgumentException("Synchronous generated write requires its original ordinary INSERT");
        }
        return synchronous;
    }

    @Override
    public void acknowledgeSynchronousGeneratedWrite(String fingerprint) {
        var entry = findByFingerprint(fingerprint).orElseThrow(() ->
                new IllegalStateException("Synchronous acknowledgement needs its original committed intent"));
        if (entry.state() != WriteCommitState.COMMITTED || !requireSynchronousWrite(entry)) {
            throw new IllegalStateException("Synchronous acknowledgement needs a COMMITTED Native output proof");
        }
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "UPDATE write_commit_journal SET deferred_work_acknowledged=TRUE "
                        + "WHERE commit_fingerprint=? AND state='COMMITTED' AND deferred_authorization_scope=?")) {
            statement.setString(1, fingerprint);
            statement.setBytes(2, entry.authorizationReceipt().authorizationScope());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Synchronous write receipt changed before its acknowledgement");
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot acknowledge synchronous generated write", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public void acknowledgeNoDeferredWork(String fingerprint) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "UPDATE write_commit_journal SET deferred_work_acknowledged=TRUE "
                        + "WHERE commit_fingerprint=? AND state='COMMITTED' "
                        + "AND convert_from(deferred_authorization_scope,'UTF8')::jsonb "
                        + "#>> '{definition,hasGeneratedColumns}' = 'false'")) {
            statement.setString(1, Objects.requireNonNull(fingerprint, "fingerprint"));
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException(
                        "No-work acknowledgement requires an exact COMMITTED absence declaration");
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot acknowledge deferred write work", failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public List<WriteCommitEntry> replayPendingEntries(Set<String> executionIds) {
        Objects.requireNonNull(executionIds, "executionIds must not be null");
        if (executionIds.isEmpty()) {
            return List.of();
        }
        if (executionIds.size() > 256) {
            throw new IllegalArgumentException(
                    "write-commit recovery batch exceeds 256 executions");
        }
        List<WriteCommitEntry> entries = new ArrayList<>();
        String placeholders = String.join(",", java.util.Collections.nCopies(
                executionIds.size(), "?"));
        String sql = SELECT_PENDING_PREFIX + placeholders + ") ORDER BY timestamp_ms ASC";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            int index = 1;
            for (String executionId : executionIds) {
                ps.setString(index++, executionId);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    entries.add(readEntry(rs));
                }
            }
        } catch (SQLException e) {
            LOG.error("event=write_commit_replay_failed error={}", e.getMessage(), e);
            throw new JournalWriteException("Failed to replay pending write commit entries", e,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
        LOG.info("event=write_commit_replay count={}", entries.size());
        return List.copyOf(entries);
    }

    @Override
    public void markAborted(String queryId, String fingerprint) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(fingerprint, "fingerprint");
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "UPDATE write_commit_journal SET state='ABORTED' WHERE query_id=? AND commit_fingerprint=? "
                        + "AND state IN ('PENDING','ABORTED') "
                        + "AND published_version IS NULL AND manifest_sha256 IS NULL AND NOT EXISTS "
                        + "(SELECT 1 FROM execution_anchor WHERE execution_id=write_commit_journal.query_id)")) {
            statement.setString(1, queryId);
            statement.setString(2, fingerprint);
            if (statement.executeUpdate() == 0) {
                throw new IllegalStateException("Abort does not match an exact unpublished pending or aborted intent");
            }
        } catch (SQLException failure) {
            throw new JournalWriteException("Cannot persist confirmed aborted write intent: " + queryId, failure,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    @Override
    public void purge(String queryId) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        try (Connection conn = dataSource.getConnection(); var statement = conn.prepareStatement(DELETE_ENTRY)) {
            statement.setString(1, queryId);
            statement.executeUpdate();
        } catch (SQLException e) {
            LOG.error("event=write_commit_purge_failed queryId={} error={}",
                    queryId, e.getMessage(), e);
            throw new JournalWriteException(
                    "Failed to purge write commit entry for queryId=" + queryId, e,
                    JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
        }
    }

    static WriteCommitEntry readEntry(ResultSet rs) throws SQLException {
        return new WriteCommitEntry(
                rs.getString("query_id"),
                rs.getString("catalog_name"),
                rs.getString("table_name"),
                WriteCommitState.valueOf(rs.getString("state")),
                rs.getLong("timestamp_ms"),
                readFragments(rs),
                rs.getString("write_mode"),
                rs.getString("idempotency_key"),
                rs.getString("tenant_id"),
                rs.getString("principal"),
                OriginalCreateAuthorizationReceiptCodec.MODE.equals(rs.getString("write_mode"))
                        ? OriginalCreateAuthorizationReceiptCodec.decode(rs.getBytes("deferred_authorization_scope"))
                                .receipt()
                        : DeferredAuthorizationScopeCodec.decodeWriteReceipt(
                                rs.getBytes("deferred_authorization_scope")),
                rs.getLong("base_snapshot_id"),
                rs.getBytes("write_output_binding"),
                rs.getString("commit_fingerprint"),
                rs.getString("owner_id"),
                rs.getString("owner_incarnation"),
                rs.getLong("execution_fencing_token"),
                readPublication(rs), readCopyFile(rs), readCdcSource(rs));
    }

    private static CdcSourceCommitIdentity readCdcSource(ResultSet result) throws SQLException {
        String streamId = result.getString("cdc_stream_id");
        if (streamId == null) {
            return null;
        }
        return CdcSourceJson.decode(streamId, result.getString("cdc_source_epoch"),
                result.getString("cdc_offset_ranges"), result.getString("cdc_event_time_evidence"),
                result.getString("cdc_watermark_policy_evidence"), result.getString("cdc_source_provider"),
                result.getString("cdc_source_incarnation"));
    }

    private static CopyFileCommitClaim readCopyFile(ResultSet result) throws SQLException {
        String key = result.getString("copy_claim_key");
        if (key == null) {
            return null;
        }
        return new CopyFileCommitClaim(key, result.getLong("copy_load_generation"),
                result.getString("copy_claim_digest"),
                result.getObject("copy_table_uuid", UUID.class).toString());
    }

    private static NativeWriteFinalization readPublication(ResultSet result) throws SQLException {
        long version = result.getLong("published_version");
        return result.wasNull() ? null : new NativeWriteFinalization(
                NativeWriteCommitOutcome.COMMITTED, version, result.getBytes("manifest_sha256"));
    }

    private static WriteCommitState admitIntent(Connection connection, PreparedStatement admission,
            WriteCommitEntry candidate) throws SQLException {
        SQLException racedRetirement = null;
        try (ResultSet result = admission.executeQuery()) {
            if (result.next()) {
                return requireExactAdmittedState(result, candidate);
            }
        } catch (SQLException failure) {
            if (!"23505".equals(failure.getSQLState())) {
                throw failure;
            }
            // A competing insert and retirement can leave only the unique compact receipt.
            racedRetirement = failure;
        }
        // A concurrent winner may be absent from the INSERT statement's original snapshot.
        try (var statement = connection.prepareStatement(SELECT_ADMISSION_RECEIPT)) {
            statement.setString(1, candidate.queryId());
            try (var result = statement.executeQuery()) {
                if (result.next()) {
                    return requireExactAdmittedState(result, candidate);
                }
                if (racedRetirement != null) {
                    throw racedRetirement;
                }
                throw new JournalWriteException("Write admission has no durable receipt for queryId="
                        + candidate.queryId(), new IllegalStateException("Missing write admission receipt"),
                        JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
            }
        }
    }

    private static WriteCommitState requireExactAdmittedState(ResultSet row, WriteCommitEntry candidate)
            throws SQLException {
        if (candidate.commitFingerprint().equals(row.getString("commit_fingerprint"))) {
            WriteCommitState state = WriteCommitState.valueOf(row.getString("state"));
            if (state != WriteCommitState.ABORTED) {
                return state;
            }
        }
        throw new JournalWriteException("Conflicting write commit intent for queryId=" + candidate.queryId(),
                new IllegalStateException("query id has a different fingerprint or a durable abort barrier"),
                JournalAdmissionOutcome.ACCEPTED_UNESTABLISHED);
    }

    private static void requireCommittedEntry(Connection connection, String queryId) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT state FROM write_commit_receipts WHERE query_id=?")) {
            statement.setString(1, queryId);
            try (var row = statement.executeQuery()) {
                if (!row.next() || !WriteCommitState.COMMITTED.name().equals(row.getString(1))) {
                    throw new IllegalStateException(
                        "Cannot commit a missing, aborted or fenced write intent: " + queryId);
                }
            }
        }
    }

    private static List<byte[]> readFragments(ResultSet row) throws SQLException {
        var fragments = row.getArray("fragments");
        try {
            return List.of((byte[][]) fragments.getArray());
        } finally {
            fragments.free();
        }
    }
}
