package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/** Final SDK publication only, under a new execution claim and table lease with the original staged inventory. */
@Internal
public final class JdbcIcebergCompactionSuccessor implements IcebergCompactionAdmission.FinalAuthority {
    private static final String DOMAIN = JdbcIcebergCatalogPublication.SETTLEMENT_DOMAIN;
    private final JdbcConnectionSource connections;
    private final CompactionPlanningRequest request;
    private final Grant grant;
    private final Runnable checkpoint;
    private final IcebergCompactionAdmission.FinalPublicationVerifier verifier;
    private final SourceCatalogDeployment deployment;

    public record Grant(ExecutionAnchor claim, String holder, long epoch) {}

    /** Installed by the coordinator for an exact qualified catalog, SDK verifier and fresh retry. */
    public JdbcIcebergCompactionSuccessor(DataSource data, CompactionPlanningRequest request, Grant grant,
            Runnable checkpoint, IcebergCompactionAdmission.FinalPublicationVerifier verifier) {
        this.connections = Objects.requireNonNull(data)::getConnection;
        this.request = Objects.requireNonNull(request);
        this.grant = Objects.requireNonNull(grant);
        this.checkpoint = Objects.requireNonNull(checkpoint);
        this.verifier = Objects.requireNonNull(verifier);
        if (!request.run().runId().toString().equals(grant.claim().executionId())
                || grant.epoch() <= request.run().epoch() || grant.holder().equals(request.run().holder())) {
            throw new IllegalArgumentException("Expected higher Iceberg publication grants for this execution");
        }
        var catalog = request.catalog();
        deployment = new SourceCatalogDeployment(catalog.getCatalogName(), catalog.getCatalogIncarnationId(),
                catalog.getCatalogRevision());
    }

    /** Cross-domain reconciliation runs under both of the catalog transaction's locked grants. */
    @FunctionalInterface
    public interface FinalPage {
        void settle(Connection c, CompactionPlanningRequest request) throws SQLException;
    }

    /** Reconcile only the original Worker output before rebuilding the format-specific publication. */
    public IcebergCompactionAdmission.PublicationInput reopen(FinalPage finalPage) {
        return transaction(c -> {
            var selected = parent(c);
            var admitted = new IcebergCompactionAdmission.Reference(
                    request.principal(), request.run(), selected.parent());
            var original = JdbcIcebergCompactionAdmissions.reopen(c, admitted);
            try (var missing = c.prepareStatement("""
                    SELECT 1 FROM compaction_pages WHERE run_id=? AND settled_at IS NULL LIMIT 1
                    """)) {
                missing.setObject(1, request.run().runId());
                try (var rows = missing.executeQuery()) {
                    if (rows.next()) {
                        finalPage.settle(c, request);
                        bindSuccessor(c);
                    }
                }
            }
            try (var query = c.prepareStatement("""
                    SELECT page_content::text FROM compaction_pages
                    WHERE run_id=? AND page_ordinal=0 AND settled_at IS NOT NULL
                    """)) {
                query.setObject(1, request.run().runId());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("No settled original Iceberg plan");
                    var plan = CompactionPlanPageCodec.fromJson(rows.getString(1)).cursor().plan();
                    return new IcebergCompactionAdmission.PublicationInput(original, request, plan);
                }
            }
        });
    }

    /** Traverse only the original durable pages in cursor order. */
    public CompactionMaintenance.SettlementSource settlements(IcebergCompactionAdmission.PublicationInput input) {
        requireRequest(input);
        return visitor -> {
            long next = 0;
            while (true) {
                long ordinal = next;
                var page = transaction(c -> JdbcCompactionSettlement.reopenPage(c, input.plan(), ordinal));
                visitor.accept(page);
                if (page.page().next().isEmpty()) return;
                next = Math.incrementExact(next);
            }
        };
    }

    @Override
    public IcebergCompactionAdmission.FinalMetadataSource openIcebergCompactionFinalMetadata(
            IcebergCompactionAdmission.PublicationInput input, CompactionMaintenance.SettlementSource settlements) {
        requireRequest(input);
        var captured = JdbcCompactionSettlement.capture(input.plan(), settlements, DOMAIN);
        return source(input, transaction(c -> inventory(c, input, captured, false)));
    }

    @Override
    public IcebergCompactionTerminalEvidence publishIcebergCompaction(IcebergCompactionAdmission.PublicationInput input,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request candidate)
            throws IOException {
        requireRequest(input);
        var captured = JdbcCompactionSettlement.capture(input.plan(), settlements, DOMAIN);
        var before = transaction(c -> inventory(c, input, captured, true));
        var verified = verifier.verify(source(input, before), settlements, candidate);
        if (!candidate.equals(verified.request())) {
            throw new IllegalStateException("Verified Iceberg candidate changed");
        }
        return transaction(c -> {
            var current = inventory(c, input, captured, true);
            if (!current.equals(before)) throw new IllegalStateException("Iceberg recovery inventory changed");
            String schema = JdbcIcebergCatalogPublication.sameCatalog(c, current.declaration());
            return JdbcIcebergCatalogPublication.publishCompaction(c, input, current.inventory(), schema, verified);
        });
    }

    private void requireRequest(IcebergCompactionAdmission.PublicationInput input) {
        if (!request.equals(input.request())) throw new IllegalStateException("Original request differs");
    }

    private IcebergCompactionAdmission.FinalMetadataSource source(IcebergCompactionAdmission.PublicationInput input,
            Selected selected) {
        var inventory = selected.inventory();
        var scope = inventory.parent().plan().scope();
        var settled = new IcebergCompactionAdmission.SettledSource(input, selected.declaration(),
                inventory.settlementSha256(), () -> transaction(c -> null),
                (ordinal, receipt) -> transaction(c -> JdbcSettledMaintenanceStageObjects.read(c, input.plan(),
                        ordinal, receipt, scope, IcebergCompactionAdmission.stageResultUri(
                                scope.tableRoot(), receipt.identity().attemptId()),
                        IcebergCompactionAdmission::isDeleteAwareReference)));
        var transactions = new JdbcMaintenanceObjectSlots.Transactions() {
            @Override public <T> T run(JdbcMaintenanceObjectSlots.Operation<T> action) {
                return transaction(c -> {
                    requireOriginal(c, input);
                    return action.run(c);
                });
            }
        };
        return new IcebergCompactionAdmission.FinalMetadataSource(settled, inventory.parent(), inventory.receipts(),
                new JdbcIcebergCompactionMetadataAuthority(input.original().admission().plan(), transactions));
    }

    private record Selected(SourceCatalogDeclaration declaration,
            JdbcIcebergCatalogPublication.CompactionInput inventory) {}

    private Selected inventory(Connection c, IcebergCompactionAdmission.PublicationInput input,
            JdbcCompactionSettlement.Expected captured, boolean verified) throws SQLException {
        var selected = requireOriginal(c, input);
        var parent = new JdbcIcebergRetainedSnapshots.AcceptedParent(selected.declaration(), selected.accepted());
        return new Selected(selected.declaration(),
                JdbcIcebergCatalogPublication.compactionInput(c, input, parent, captured, verified));
    }

    private JdbcIcebergRetainedSnapshots.ReferenceSelection requireOriginal(Connection c,
            IcebergCompactionAdmission.PublicationInput input) throws SQLException {
        var original = parent(c);
        if (!input.original().admission().parent().equals(original.parent())) {
            throw new IllegalStateException("Iceberg recovery requires the original accepted parent");
        }
        JdbcIcebergCompactionAdmissions.requireRecorded(c, input.original());
        return original;
    }

    private JdbcIcebergRetainedSnapshots.ReferenceSelection parent(Connection c) throws SQLException {
        var selected = JdbcIcebergRetainedSnapshots.selectReference(c, deployment, request.key()).orElseThrow();
        if (!request.matchesDeployment(selected.declaration())) throw new IllegalStateException("Deployment changed");
        return selected;
    }

    private <T> T transaction(JdbcMaintenanceObjectSlots.Operation<T> action) {
        checkpoint.run();
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(c);
                JdbcCatalogWriteGuard.requireCatalog(c, request.tenant(), deployment);
                bindSuccessor(c);
                T result = action.run(c);
                c.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Unconfirmed Iceberg successor publication", failure);
        }
    }

    private void bindSuccessor(Connection c) throws SQLException {
        var claim = grant.claim();
        try (var query = c.prepareStatement("""
                SELECT set_config('pangrova.iceberg_successor',jsonb_build_object(
                    'run', r.run_id::text,'owner', ?::text,'incarnation', ?::text,'fence', ?::bigint,
                    'holder', ?::text,'epoch', ?::bigint,'deadline', ?::bigint)::text,true)
                FROM table_control_maintenance_run r
                WHERE r.run_id=? AND r.table_id=? AND r.actor=? AND r.version_before=?
                    AND r.details->>'maintenance_tenant'=? AND r.details->>'compaction_catalog_sha256'=?
                    AND r.details->>'compaction_table_sha256'=? AND r.details->>'compaction_security_sha256'=?
                    AND r.details->>'compaction_deadline_ms'=? AND r.details->>'lease_holder'=?
                    AND r.details->>'lease_epoch'=? AND r.state='RUNNING'
                    AND NOT EXISTS (SELECT 1 FROM compaction_prepared_plan_pages p WHERE p.run_id=r.run_id)
                FOR UPDATE OF r
                """)) {
            int i = 1;
            query.setString(i++, claim.ownerId());
            query.setString(i++, claim.ownerIncarnation());
            query.setLong(i++, claim.fencingToken());
            query.setString(i++, grant.holder());
            query.setLong(i++, grant.epoch());
            query.setLong(i++, claim.expiresAt().toEpochMilli());
            query.setObject(i++, request.run().runId());
            query.setObject(i++, request.run().tableId());
            query.setString(i++, request.principal());
            query.setString(i++, request.run().versionBefore());
            query.setString(i++, request.tenant());
            query.setString(i++, request.catalogSha256());
            query.setString(i++, request.tableSha256());
            query.setString(i++, request.securitySha256());
            query.setString(i++, Long.toString(request.deadlineEpochMs()));
            query.setString(i++, request.run().holder());
            query.setString(i, Long.toString(request.run().epoch()));
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Iceberg publication request changed");
            }
        }
        try (var query = c.prepareStatement("SELECT iceberg_compaction_successor_active(?)")) {
            query.setObject(1, request.run().runId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) {
                    throw new IllegalStateException("Iceberg successor lost grants");
                }
            }
        }
    }
}
