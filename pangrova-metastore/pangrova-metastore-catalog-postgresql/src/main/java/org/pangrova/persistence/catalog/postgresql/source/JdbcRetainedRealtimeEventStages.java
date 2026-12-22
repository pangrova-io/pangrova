package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.TerminalReceipt;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;

import java.net.URI;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Exact, paged historical metadata under an already-held accepted source. Not a read grant or a live-head scan. */
final class JdbcRetainedRealtimeEventStages {
    private static final int MAX_PAGE = 1024;
    private static final int MERGE_BASE_PARAMETER = 11;
    private static final int MAX_FRAGMENT_ROWS = 10_000;

    private JdbcRetainedRealtimeEventStages() {}

    /** The caller's existing read authority owns this frozen receipt selection and source hold. */
    record Selection(SourceTableKey key, AcceptedSourceSnapshot base, SnapshotPinOwner owner,
            String commitFingerprint, String stream, String checkpoint, CdcSourceIncarnation source) {
        Selection {
            Objects.requireNonNull(key);
            Objects.requireNonNull(base);
            Objects.requireNonNull(owner);
            Objects.requireNonNull(source);
            Sha256Digests.requireSha256(commitFingerprint, "original event commit fingerprint");
            if (!key.tenant().equals(base.tenant()) || stream == null || stream.isBlank()
                    || checkpoint == null || checkpoint.isBlank()
                    || !Sha256Digests.isSha256Hex(base.exactRevisionScopeSha256())) {
                throw new IllegalArgumentException("Incomplete original retained event selection");
            }
        }
    }

    record Extent(String topic, int partition, long firstOffset, long lastOffsetExclusive, String shardId, int rows) {
        Extent {
            if (topic == null || topic.isBlank() || partition < 0 || firstOffset < 0
                    || lastOffsetExclusive <= firstOffset || shardId == null || !shardId.matches("[0-9a-f]{32}")
                    || rows <= 0 || rows > MAX_FRAGMENT_ROWS) {
                throw new IllegalArgumentException("Invalid original retained event extent");
            }
        }
    }

    record Stage(Extent extent, TerminalReceipt terminal, ExactObjectRevision original, long originalObjectReadBytes) {
        Stage {
            Objects.requireNonNull(extent);
            Objects.requireNonNull(terminal);
            Objects.requireNonNull(original);
            if (originalObjectReadBytes <= 0 || original.sizeBytes() > originalObjectReadBytes) {
                throw new IllegalArgumentException("Retained stage exceeds its original object grant");
            }
        }
    }

    /** The canonical stage digest is a stable immutable cursor, independent of the SDK's physical row order. */
    record Page(List<Stage> stages, String nextStageSha256) {
        Page { stages = List.copyOf(stages); }
    }

    static Page read(Connection connection, Selection selection, String afterStageSha256, int limit)
            throws SQLException {
        if (connection.getAutoCommit() || limit <= 0 || limit > MAX_PAGE || afterStageSha256 == null
                || (!afterStageSha256.isEmpty() && !Sha256Digests.isSha256Hex(afterStageSha256))) {
            throw new IllegalArgumentException("Original retained event page requires a bounded existing transaction");
        }
        requireHold(connection, selection);
        String execution = requireCommitted(connection, selection);
        var result = new ArrayList<Stage>();
        try (var rows = connection.prepareStatement("""
                SELECT s.*,o.worker_realtime_event,i.query_id AS issued_execution,i.task_id AS issued_task,
                    i.admission_seal,i.physical_write_allocation
                FROM write_commit_reserved_objects s
                LEFT JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
                LEFT JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
                WHERE s.execution_id=? AND s.realtime_event_slot IS NOT NULL
                    AND (s.realtime_event_terminal->>'stageSha256') COLLATE "C">?
                ORDER BY (s.realtime_event_terminal->>'stageSha256') COLLATE "C" LIMIT ?
                """)) {
            rows.setString(1, execution);
            rows.setString(2, afterStageSha256);
            rows.setInt(3, limit + 1);
            try (var row = rows.executeQuery()) {
                while (row.next()) result.add(stage(row, selection, execution));
            }
        }
        if (result.size() <= limit) return new Page(result, "");
        result.remove(limit);
        return new Page(result, result.get(result.size() - 1).terminal().stageSha256());
    }

    private static void requireHold(Connection connection, Selection selection) throws SQLException {
        var base = selection.base();
        JdbcSourceNamespace.requireCurrent(connection, base.deployment(), base.datasetUri());
        if (JdbcSourceExactClosures.accepted(connection, base).isEmpty()) {
            throw new IllegalStateException("Original retained event base has no exact accepted closure");
        }
        // Existing accepted source ownership: this is validation only, not a second pin or retention ledger.
        try (var read = connection.prepareStatement("""
                SELECT 1 FROM managed_source_retained_snapshot_pins p
                JOIN managed_source_publications m ON m.fingerprint=p.fingerprint
                    AND m.catalog_name=p.catalog_name AND m.catalog_incarnation=p.catalog_incarnation
                    AND m.tenant_id=p.tenant_id AND m.table_id=p.table_id AND m.published_version=p.published_version
                WHERE p.catalog_name=? AND p.catalog_incarnation=? AND p.tenant_id=? AND p.table_id=?
                    AND p.published_version=? AND p.fingerprint=? AND p.owner_namespace=? AND p.owner_generation=?
                    AND p.owner_attempt=? AND p.released_at IS NULL AND m.state='ACCEPTED'
                    AND m.schema_name=? AND m.table_name=? AND m.dataset_uri=? AND m.generation=?
                FOR SHARE OF p
                """)) {
            int column = 1;
            read.setString(column++, base.deployment().catalog());
            read.setString(column++, base.deployment().incarnation());
            read.setString(column++, base.tenant());
            read.setString(column++, base.tableId());
            read.setLong(column++, base.version());
            read.setString(column++, base.membershipId());
            read.setString(column++, selection.owner().indexId());
            read.setInt(column++, selection.owner().generation());
            read.setString(column++, selection.owner().attemptId());
            read.setString(column++, selection.key().table().schema());
            read.setString(column++, selection.key().table().table());
            read.setString(column++, base.datasetUri());
            read.setLong(column, base.generation());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original retained event source hold is unavailable");
            }
        }
    }

    /** The compact receipt and V156 inventory remain authoritative even after ordinary redo retirement. */
    private static String requireCommitted(Connection connection, Selection selection) throws SQLException {
        var base = selection.base();
        try (var read = connection.prepareStatement("""
                SELECT query_id FROM write_commit_receipts WHERE commit_fingerprint=? AND tenant_id=?
                    AND catalog_name=? AND table_name=? AND state='COMMITTED' AND write_mode=?
                    AND base_snapshot_id=? AND cdc_stream_id=? AND cdc_source_epoch=?
                    AND cdc_source_provider=? AND cdc_source_incarnation=?
                    AND realtime_merge_base=?
                    AND realtime_event_terminal_cohort(query_id,commit_fingerprint,base_snapshot_id,
                        cdc_event_time_evidence,NULL)
                FOR SHARE
                """)) {
            read.setString(1, selection.commitFingerprint());
            read.setString(2, base.tenant());
            read.setString(3, base.deployment().catalog());
            read.setString(4, selection.key().table().schema() + "." + selection.key().table().table());
            read.setString(5, RealtimeCdcOutputHandle.MODE);
            read.setLong(6, base.version());
            read.setString(7, selection.stream());
            read.setString(8, selection.checkpoint());
            read.setString(9, selection.source().provider());
            read.setString(10, selection.source().incarnation());
            read.setString(MERGE_BASE_PARAMETER, base.membershipId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original committed event receipt is unavailable");
                return row.getString(1);
            }
        }
    }

    private static Stage stage(ResultSet row, Selection selection, String execution) throws SQLException {
        var extent = read(row.getString("realtime_event_slot"), Extent.class);
        var terminal = read(row.getString("realtime_event_terminal"), TerminalReceipt.class);
        var issued = read(row.getString("physical_write_allocation"), PhysicalWriteIssuance.class);
        var original = ExactObjectRevision.restore(row.getString("provider"), row.getString("storage_scope"),
                row.getString("object_key"), row.getString("object_version"), row.getLong("bytes")).orElseThrow();
        requireOriginalSlot(row, selection, terminal, original, issued, execution);
        requireExtent(selection, terminal, extent, issued.realtimeEventExtent());
        return new Stage(extent, terminal, original, issued.realtimeEventExtent().maximumBytes());
    }

    private static void requireOriginalSlot(ResultSet row, Selection selection, TerminalReceipt terminal,
            ExactObjectRevision original, PhysicalWriteIssuance issued, String execution) throws SQLException {
        var base = selection.base();
        if (!row.getBoolean("worker_realtime_event") || !"VERIFIED".equals(row.getString("state"))
                || !execution.equals(row.getString("issued_execution"))
                || !terminal.taskId().equals(row.getString("issued_task"))
                || !Sha256Digests.matchesSha256(row.getBytes("admission_seal"), row.getString("fingerprint"))
                || !Sha256Digests.equalSha256(selection.commitFingerprint(), terminal.commitFingerprint())
                || !Sha256Digests.equalSha256(HexFormat.of().formatHex(row.getBytes("sha256")),
                        terminal.fragmentSha256()) || terminal.baseVersion() != base.version()) {
            throw new IllegalStateException("Original committed event stage differs from its terminal receipt");
        }
        requireSlotScope(row, selection, original);
        requireIssuedLocation(row, selection, terminal, original, issued);
    }

    private static void requireSlotScope(ResultSet row, Selection selection, ExactObjectRevision original)
            throws SQLException {
        var base = selection.base();
        if (!base.tenant().equals(row.getString("tenant_id"))
                || !base.deployment().catalog().equals(row.getString("catalog_name"))
                || !base.deployment().incarnation().equals(row.getString("catalog_incarnation"))
                || !selection.key().table().schema().equals(row.getString("schema_name"))
                || !selection.key().table().table().equals(row.getString("table_name"))
                || !base.datasetUri().equals(row.getString("table_root"))
                || !base.exactRevisionScopeSha256().equals(original.scopeSha256())
                || original.sizeBytes() <= 0 || original.sizeBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES) {
            throw new IllegalStateException("Original committed event stage differs from the retained physical slot");
        }
    }

    private static void requireIssuedLocation(ResultSet row, Selection selection, TerminalReceipt terminal,
            ExactObjectRevision original, PhysicalWriteIssuance issued) throws SQLException {
        var base = selection.base();
        String target = base.deployment().catalog() + "." + selection.key().table().schema() + "."
                + selection.key().table().table();
        String uri = issued.objectLocation() + "/fragment-" + terminal.fragmentSha256() + ".arrow";
        var route = URI.create(uri);
        if (!issued.tenantId().equals(base.tenant()) || !issued.catalogName().equals(base.deployment().catalog())
                || !issued.catalogIncarnation().equals(base.deployment().incarnation())
                || issued.catalogRevision() != row.getLong("catalog_revision")
                || issued.catalogRevision() > base.deployment().revision()
                || !issued.targetTable().equals(target) || issued.baseSnapshotId() != base.version()
                || !issued.objectLocation().startsWith(base.datasetUri() + "/_pangrova/realtime-staging/")
                || !uri.equals(row.getString("uri")) || !original.provider().name().equalsIgnoreCase(route.getScheme())
                || !original.objectKey().equals(route.getRawPath().substring(1))) {
            throw new IllegalStateException("Original retained event stage differs from its exact issued locator");
        }
    }

    private static void requireExtent(Selection selection, TerminalReceipt terminal, Extent extent,
            PhysicalWriteIssuance.RealtimeEventExtent issued) {
        var base = selection.base();
        var hex = HexFormat.of();
        byte[] shard = hex.parseHex(CdcEventIdentity.shardId(selection.source(), extent.topic(), extent.partition())
                .toString().replace("-", ""));
        if (!MessageDigest.isEqual(hex.parseHex(extent.shardId()), shard)
                || !MessageDigest.isEqual(hex.parseHex(terminal.shardId()), shard)
                || terminal.matchedRows() != extent.rows() || issued == null
                || !issued.stream().equals(selection.stream()) || !issued.checkpointId().equals(selection.checkpoint())
                || !issued.sourceProvider().equals(selection.source().provider())
                || !issued.sourceIncarnation().equals(selection.source().incarnation())
                || !issued.acceptedMembership().equals(base.membershipId())
                || !issued.acceptedManifestSha256().equals(HexFormat.of().formatHex(base.manifestSha256()))
                || issued.ranges().stream().noneMatch(range -> range.topic().equals(extent.topic())
                    && range.partition() == extent.partition() && range.start() <= extent.firstOffset()
                    && range.end() >= extent.lastOffsetExclusive())) {
            throw new IllegalStateException("Original committed event stage differs from its immutable source extent");
        }
    }

    private static <T> T read(String value, Class<T> type) {
        if (value == null) throw new IllegalStateException("Original retained event evidence is absent");
        try {
            return CanonicalJsonMapper.readValue(value, type);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Invalid original retained event evidence", failure);
        }
    }
}
