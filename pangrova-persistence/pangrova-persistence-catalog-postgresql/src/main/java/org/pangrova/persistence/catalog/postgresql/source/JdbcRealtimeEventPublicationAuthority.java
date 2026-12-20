package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.PublicationStage;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** Retains original immutable stage and terminal Native facts under the same existing publication owner. */
public final class JdbcRealtimeEventPublicationAuthority implements RealtimeEventPublicationAuthority {
    private final JdbcConnectionSource connections;
    private final CurrentModelAuthority models;
    private final TableControlWriteAuthority authority;

    public JdbcRealtimeEventPublicationAuthority(DataSource dataSource, CurrentModelAuthority models,
            TableControlWriteAuthority authority) {
        this.connections = Objects.requireNonNull(dataSource)::getConnection;
        this.models = Objects.requireNonNull(models);
        this.authority = Objects.requireNonNull(authority);
    }

    @Override
    public Optional<MergedBase> requireObservation(Observation original) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(c);
                var base = original.base();
                var guard = new JdbcCatalogWriteGuard(base.deployment(), models, authority);
                guard.requireCatalog(c, base.tenant());
                var name = original.authorization().declaration().table();
                String table = name.schema() + "." + name.table();
                guard.requireRealtimeEventAuthority(c, original.principal(), base.tenant(),
                        base.deployment().catalog(), table, original.authorization());
                var merged = requireCurrentBase(c, base, name);
                c.commit();
                return merged;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    c.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Original authorized event observation is unavailable", failure);
        }
    }

    @Override
    public List<VerifiedStage> requireVerifiedStages(Claim claim) {
        return withVerifiedCohort(claim, (connection, verified) -> verified);
    }

    @Override
    public void recordTerminal(Claim claim, TerminalReceipt terminal) {
        Objects.requireNonNull(terminal);
        withVerifiedCohort(claim, (connection, verified) -> {
            var selected = verified.stream().filter(stage -> !stage.stage().empty()
                    && Sha256Digests.matchesSha256(stage.stage().encoded(), terminal.stageSha256()))
                    .findFirst().orElseThrow(() ->
                            new IllegalStateException("Terminal event stage is not in its cohort"));
            terminal.requireStage(claim, selected.stage());
            if (selected.terminal().isPresent()) {
                if (!selected.terminal().orElseThrow().equals(terminal)) {
                    throw new IllegalStateException("Original terminal event receipt cannot be replaced");
                }
                return null;
            }
            terminal.observation().requireOwner(claim.owner());
            try (var update = connection.prepareStatement("""
                    UPDATE write_commit_reserved_objects SET realtime_event_terminal=CAST(? AS jsonb)
                    WHERE execution_id=? AND uri=? AND state='VERIFIED' AND realtime_event_slot IS NOT NULL
                        AND realtime_event_terminal IS NULL
                    """)) {
                update.setString(1, CanonicalJsonMapper.writeValueAsStringUnchecked(terminal));
                update.setString(2, claim.context().executionId());
                update.setString(3, claim.allocation().acceptedBase().datasetUri() + "/"
                        + selected.stage().original().relativePath());
                if (update.executeUpdate() != 1) {
                    throw new IllegalStateException(
                            "Original verified event slot no longer accepts its terminal receipt");
                }
            }
            return null;
        });
    }

    @FunctionalInterface
    private interface CohortAction<T> {
        T apply(Connection connection, List<VerifiedStage> stages) throws SQLException;
    }

    private <T> T withVerifiedCohort(Claim claim, CohortAction<T> action) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                JdbcExecutionIdentityLock.lock(connection, claim.owner().executionId());
                requireCurrent(connection, claim);
                var intent = JdbcWriteCommitJournal.lockIntent(connection, claim.context().executionId());
                requireIntent(claim, intent);
                var base = claim.allocation().acceptedBase();
                var guard = new JdbcCatalogWriteGuard(base.deployment(), models, authority);
                guard.requireCatalog(connection, base.tenant());
                guard.requireRealtimeEventAuthority(connection, intent.principal(), intent.tenantId(),
                        intent.catalogName(), intent.tableName(), intent.authorizationReceipt());
                requireCurrentBase(connection, base, intent.authorizationReceipt().declaration().table());
                T result = action.apply(connection, requireCohort(connection, claim, intent));
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Original verified event publication cohort is unavailable", failure);
        }
    }

    private static void requireCurrent(Connection c, Claim claim) throws SQLException {
        try (var lock = c.prepareStatement("""
                SELECT 1 FROM execution_anchor x JOIN write_commit_journal w ON w.query_id=x.execution_id
                WHERE x.execution_id=? AND x.owner_id=? AND x.owner_incarnation=? AND x.fencing_token=?
                    AND x.expires_at>clock_timestamp()
                    AND w.state='PENDING' AND w.publication_started AND w.write_mode=?
                    AND w.commit_fingerprint=? AND w.published_version IS NULL AND w.manifest_sha256 IS NULL
                FOR SHARE OF x,w
                """)) {
            var owner = claim.owner();
            lock.setString(1, owner.executionId());
            lock.setString(2, owner.ownerId());
            lock.setString(3, owner.ownerIncarnation());
            lock.setLong(4, owner.fencingToken());
            lock.setString(5, RealtimeCdcOutputHandle.MODE);
            lock.setString(6, claim.context().commitFingerprint());
            try (var row = lock.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original event publication owner is unavailable");
            }
        }
    }

    private static Optional<MergedBase> requireCurrentBase(Connection c, AcceptedSourceSnapshot base,
            QualifiedTableName table) throws SQLException {
        if (!base.deployment().catalog().equals(table.catalog())) {
            throw new SecurityException("Original event store authorization belongs to another catalog");
        }
        try (var read = c.prepareStatement("""
                SELECT 1 FROM managed_source_heads h
                JOIN managed_source_publications p
                    USING(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,table_id,
                          generation,dataset_uri)
                WHERE h.catalog_name=? AND h.catalog_incarnation=? AND h.tenant_id=?
                    AND h.schema_name=? AND h.table_name=? AND h.table_id=? AND h.dataset_uri=?
                    AND h.generation=? AND h.visible_version=? AND h.schema_sha256=?
                    AND p.fingerprint=? AND p.state='ACCEPTED' AND h.visible_version=p.published_version
                    AND h.revision=p.base_revision+1 AND h.schema_sha256=p.schema_sha256
                    AND h.row_count=p.row_count AND h.payload=p.payload FOR SHARE OF h,p
                """)) {
            int column = 1;
            read.setString(column++, table.catalog());
            read.setString(column++, base.deployment().incarnation());
            read.setString(column++, base.tenant());
            read.setString(column++, table.schema());
            read.setString(column++, table.table());
            read.setString(column++, base.tableId());
            read.setString(column++, base.datasetUri());
            read.setLong(column++, base.generation());
            read.setLong(column++, base.version());
            read.setBytes(column++, base.schemaSha256());
            read.setString(column, base.membershipId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original event store base changed");
                if (base.version() == 3) {
                    var retained = JdbcRealtimeEventAcceptedSource.retained(c, base.deployment(), base);
                    if (!retained.key().table().schema().equals(table.schema())
                            || !retained.key().table().table().equals(table.table())) {
                        throw new IllegalStateException("Original merged event table changed");
                    }
                    return retained.merged();
                }
            }
        }
        JdbcSourceNamespace.requireCurrent(c, base.deployment(), base.datasetUri());
        if (base.version() != 2 || JdbcSourceExactClosures.accepted(c, base).isEmpty()) {
            throw new IllegalStateException("Realtime event publication lacks its accepted original exact closure");
        }
        return Optional.empty();
    }

    private static void requireIntent(Claim claim, WriteCommitEntry intent) {
        var context = claim.context();
        if (intent.state() != WriteCommitState.PENDING || !RealtimeCdcOutputHandle.MODE.equals(intent.writeMode())
                || !intent.queryId().equals(context.executionId())
                || !intent.commitFingerprint().equals(context.commitFingerprint())
                || !intent.tenantId().equals(context.tenantId()) || !intent.principal().equals(context.principal())
                || !intent.authorizationReceipt().equals(context.authorizationReceipt())
                || !Arrays.equals(intent.writeOutputBinding(), context.writeOutputBinding())
                || intent.baseSnapshotId() != context.baseSnapshotId()
                || !Objects.equals(intent.cdcSource(), context.cdcSource())
                || intent.copyFile() != null || intent.publication() != null || intent.ownerId() == null
                || claim.owner().fencingToken() < intent.executionFencingToken()
                || claim.owner().fencingToken() == intent.executionFencingToken()
                    && (!claim.owner().ownerId().equals(intent.ownerId())
                        || !claim.owner().ownerIncarnation().equals(intent.ownerIncarnation()))
                || !intent.catalogName().equals(claim.allocation().acceptedBase().deployment().catalog())
                || intent.fragments().isEmpty()) {
            throw new IllegalStateException("Realtime publication differs from its immutable original journal");
        }
    }

    private record Prepared(byte[] seal, byte[] compact, String attemptSha, PhysicalWriteIssuance inventory) {}

    private static Map<String, Prepared> prepared(Connection c, WriteCommitEntry intent) throws SQLException {
        var result = new LinkedHashMap<String, Prepared>();
        try (var read = c.prepareStatement("""
                SELECT p.task_id,p.attempt_sha256,p.compact_receipt,i.admission_seal,i.physical_write_allocation
                FROM cdc_prepared_worker_execution p JOIN physical_write_issuance_inventory i
                  ON i.query_id=p.execution_id AND i.task_id=p.task_id AND i.coordinator_id=p.original_owner
                  AND i.owner_incarnation=p.original_incarnation AND i.owner_fencing_token=p.original_token
                WHERE p.execution_id=? AND p.commit_fingerprint=? AND p.original_owner=?
                    AND p.original_incarnation=? AND p.original_token=?
                ORDER BY p.task_id LIMIT ?
                """)) {
            read.setString(1, intent.queryId());
            read.setString(2, intent.commitFingerprint());
            read.setString(3, intent.ownerId());
            read.setString(4, intent.ownerIncarnation());
            read.setLong(5, intent.executionFencingToken());
            read.setInt(6, CdcPreparedExecution.MAX_TASKS + 1);
            try (var row = read.executeQuery()) {
                while (row.next()) {
                    var value = new Prepared(row.getBytes("admission_seal"), row.getBytes("compact_receipt"),
                            row.getString("attempt_sha256"), inventory(row.getString("physical_write_allocation")));
                    if (result.putIfAbsent(row.getString("task_id"), value) != null) {
                        throw new IllegalStateException("Ambiguous original event task cohort");
                    }
                }
            }
        }
        if (result.isEmpty() || result.size() > CdcPreparedExecution.MAX_TASKS) {
            throw new IllegalStateException("Original joined event task cohort is incomplete");
        }
        return result;
    }

    private static PhysicalWriteIssuance inventory(String serialized) {
        try {
            return CanonicalJsonMapper.readValue(serialized, PhysicalWriteIssuance.class);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Invalid original event physical issuance", failure);
        }
    }

    private static List<VerifiedStage> requireCohort(Connection c, Claim claim, WriteCommitEntry intent)
            throws SQLException {
        var tasks = prepared(c, intent);
        var all = intent.fragments().stream().map(RealtimeEventStageReceipts::publication).toList();
        var groups = all.stream().collect(Collectors.groupingBy(PublicationStage::taskId));
        if (!groups.keySet().equals(tasks.keySet())
                || all.stream().anyMatch(stage -> !stage.executionId().equals(intent.queryId()))) {
            throw new IllegalStateException("Original event intent differs from its complete joined Worker cohort");
        }
        var target = intent.catalogName() + "." + intent.tableName();
        var output = RealtimeEventTaskContract.publication(claim, target);
        var ranges = new HashSet<OffsetRange>();
        var terminals = new LinkedHashMap<String, TerminalReceipt>();
        for (var task : tasks.entrySet()) {
            var prepared = task.getValue();
            var i = prepared.inventory();
            requireAllocation(claim, target, output, i);
            var extent = i.realtimeEventExtent();
            for (var range : extent.ranges()) {
                if (!ranges.add(new OffsetRange(range.topic(), range.partition(), range.start(), range.end()))) {
                    throw new IllegalStateException("Original event cohort has duplicate source intervals");
                }
            }
            var group = groups.get(task.getKey());
            requireSlots(c, claim, prepared, group, terminals);
        }
        if (!ranges.equals(new HashSet<>(intent.cdcSource().ranges()))) {
            throw new IllegalStateException("Original event cohort differs from the frozen complete source range");
        }
        RealtimeEventStageReceipts.requireCompletePublication(all,
                intent.cdcSource().eventTimeEvidence().orElseThrow());
        // Preserve the immutable original journal order, not database or arrival order.
        var readBudgets = tasks.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
                item -> item.getValue().inventory().realtimeEventExtent().maximumBytes()));
        return all.stream().map(stage -> new VerifiedStage(stage, readBudgets.get(stage.taskId()),
                Optional.ofNullable(terminals.get(Sha256Digests.sha256Hex(stage.encoded()))))).toList();
    }

    private static void requireAllocation(Claim claim, String target,
            RealtimeEventTaskContract.PublicationOutput output, PhysicalWriteIssuance i) {
        var base = claim.allocation().acceptedBase();
        var extent = i.realtimeEventExtent();
        var context = claim.context();
        var source = context.cdcSource();
        var physical = source.physicalSource().orElseThrow();
        if (extent == null || !i.tenantId().equals(context.tenantId()) || !i.targetTable().equals(target)
                || !i.catalogName().equals(base.deployment().catalog())
                || !i.catalogIncarnation().equals(base.deployment().incarnation())
                || i.catalogRevision() != base.deployment().revision() || i.baseSnapshotId() != base.version()
                || !i.writeId().equals(claim.allocation().writeId().toString())
                || !i.outputHandleSha256().equals(output.outputHandleSha256())
                || !i.allocationSha256().equals(output.allocationSha256())
                || !extent.stream().equals(source.streamId()) || !extent.checkpointId().equals(source.sourceEpoch())
                || !extent.sourceProvider().equals(physical.provider())
                || !extent.sourceIncarnation().equals(physical.incarnation())
                || !extent.acceptedMembership().equals(base.membershipId())
                || !extent.acceptedManifestSha256().equals(HexFormat.of().formatHex(base.manifestSha256()))
                || !extent.authorizationSha256().equals(output.authorizationSha256())
                || !i.objectLocation().equals(base.datasetUri() + "/" + claim.allocation().stagingPrefix()
                    + "/attempt-" + i.generation())) {
            throw new IllegalStateException(
                    "Original event physical issuance differs from the actual frozen allocation");
        }
    }

    private static void requireSlots(Connection c, Claim claim, Prepared prepared, List<PublicationStage> group,
            Map<String, TerminalReceipt> terminals) throws SQLException {
        var actual = new LinkedHashMap<String, PublicationStage>();
        long bytes = 0;
        long budget = prepared.inventory().realtimeEventExtent().maximumBytes();
        String root = claim.allocation().acceptedBase().datasetUri();
        for (var stage : group) {
            stage.requirePrepared(prepared.seal(), prepared.compact(), prepared.attemptSha(), prepared.inventory());
            if (stage.empty()) {
                if (group.size() != 1) throw new IllegalStateException("Empty event completion is not exclusive");
                continue;
            }
            String uri = root + "/" + stage.original().relativePath();
            if (!uri.equals(prepared.inventory().objectLocation() + "/fragment-"
                    + stage.original().contentSha256() + ".arrow")
                    || !stage.revision().scopeSha256().equals(
                            claim.allocation().acceptedBase().exactRevisionScopeSha256())
                    || actual.putIfAbsent(uri, stage) != null) {
                throw new IllegalStateException("Original event stage differs from its admitted exact object");
            }
            bytes = Math.addExact(bytes, stage.revision().sizeBytes());
        }
        if (bytes > budget) throw new IllegalStateException("Retained event stage exceeds its original task grant");
        String fingerprint = Sha256Digests.sha256Hex(prepared.seal());
        try (var read = c.prepareStatement("""
                SELECT s.* FROM write_commit_reserved_objects s JOIN iceberg_object_owners o
                   ON o.fingerprint=s.fingerprint
                WHERE s.fingerprint=? AND o.worker_realtime_event
                """)) {
            read.setString(1, fingerprint);
            try (var rows = read.executeQuery()) {
                while (rows.next()) {
                    var stage = actual.remove(rows.getString("uri"));
                    if (stage == null || !matchesSlot(rows, stage)) {
                        throw new IllegalStateException("Original event slot is not an exact VERIFIED member");
                    }
                    var stored = rows.getString("realtime_event_terminal");
                    if (stored != null) {
                        var terminal = readTerminal(stored);
                        terminal.requireStage(claim, stage);
                        if (terminals.putIfAbsent(terminal.stageSha256(), terminal) != null) {
                            throw new IllegalStateException("Ambiguous original event terminal receipt");
                        }
                    }
                }
            }
        }
        if (!actual.isEmpty()) throw new IllegalStateException("Original event intent lacks durable VERIFIED slots");
    }

    private static TerminalReceipt readTerminal(String stored) {
        try {
            return CanonicalJsonMapper.readValue(stored, TerminalReceipt.class);
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Invalid original terminal event receipt", malformed);
        }
    }

    private static boolean matchesSlot(java.sql.ResultSet row, PublicationStage stage) throws SQLException {
        var original = stage.original();
        var revision = stage.revision();
        return "VERIFIED".equals(row.getString("state"))
                && revision.provider().name().equals(row.getString("provider"))
                && revision.scopeSha256().equals(row.getString("storage_scope"))
                && revision.objectKey().equals(row.getString("object_key"))
                && revision.versionId().equals(row.getString("object_version"))
                && revision.sizeBytes() == row.getLong("bytes")
                && Arrays.equals(original.contentDigest(), row.getBytes("sha256"))
                && sameMetadata(row.getString("realtime_event_slot"),
                    JdbcRealtimeEventStageAuthority.fragmentMetadata(original));
    }

    private static boolean sameMetadata(String stored, String original) {
        try {
            return CanonicalJsonMapper.readTree(stored).equals(CanonicalJsonMapper.readTree(original));
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Invalid original retained event slot metadata", malformed);
        }
    }
}
