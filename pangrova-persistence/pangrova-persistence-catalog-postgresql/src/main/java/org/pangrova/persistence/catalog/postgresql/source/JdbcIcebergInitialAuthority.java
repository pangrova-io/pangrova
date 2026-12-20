package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergInitialCreateContract;
import org.pangrova.protocol.catalog.IcebergInitialSeed;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.security.codec.authorization.OriginalCreateAuthorizationReceiptCodec;
import org.pangrova.persistence.query.postgresql.state.JdbcStatementAdmission;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** Exact original CREATE owner; ordinary ACTIVE Iceberg write authority is never used for isolated preparation. */
@Internal
public final class JdbcIcebergInitialAuthority {
    private final JdbcConnectionSource connections;
    private final SourceCatalogDeployment deployment;
    private final ExecutionTransactionFence fence;
    private final JdbcCatalogWriteGuard guard;

    /** Bind this private owner to the original catalog, execution and table authorities. */
    public JdbcIcebergInitialAuthority(DataSource data, SourceCatalogDeployment deployment,
            ExecutionTransactionFence fence, CurrentModelAuthority models, TableControlWriteAuthority tables) {
        connections = Objects.requireNonNull(data)::getConnection;
        this.deployment = Objects.requireNonNull(deployment);
        this.fence = Objects.requireNonNull(fence);
        guard = new JdbcCatalogWriteGuard(deployment, models, tables);
    }

    /** Installed host lends only its existing current CREATE grant evaluator and registration owner. */
    public interface Registration {
        void authorize(Connection connection, WriteCommitEntry intent) throws SQLException;
        void reserve(Connection connection, Prepared original) throws SQLException;
        void activate(Connection connection, Prepared original) throws SQLException;
    }

    @FunctionalInterface public interface SeedCheck {
        void require(SourceCatalogDeclaration declaration, IcebergInitialSeed seed);
    }

    public record Prepared(WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan, IcebergInitialSeed seed) {
        public Prepared {
            seed.requirePlan(plan);
            if (!intent.queryId().equals(plan.executionId()) || !intent.commitFingerprint().equals(plan.fingerprint())
                    || !intent.tenantId().equals(plan.tenant())
                    || !intent.catalogName().equals(plan.deployment().catalog())
                    || !intent.tableName().equals(plan.qualifiedTable())) {
                throw new IllegalArgumentException("Initial Iceberg seed differs from its exact original intent");
            }
        }
    }

    /** Decode the exact original durable CREATE seed, never a fresh physical allocation. */
    public Prepared original(WriteCommitEntry intent) {
        var binding = IcebergInitialCreateContract.decode(intent.writeOutputBinding());
        var receipt = OriginalCreateAuthorizationReceiptCodec.decode(
                intent.authorizationReceipt().authorizationScope());
        var name = receipt.receipt().declaration().table();
        if (!OriginalCreateAuthorizationReceiptCodec.MODE.equals(intent.writeMode())
                || !receipt.receipt().equals(intent.authorizationReceipt()) || intent.baseSnapshotId() != -1
                || intent.copyFile() != null || intent.cdcSource() != null || intent.publication() != null
                || !intent.fragments().isEmpty() || !deployment.catalog().equals(name.catalog())) {
            throw new IllegalArgumentException("Expected the original empty Iceberg CREATE statement");
        }
        var seed = binding.seed();
        var plan = new CatalogWriteObjectReservation.Plan(intent.queryId(), intent.commitFingerprint(), deployment,
                intent.tenantId(), name.schema(), name.table(), binding.controlTableId(), seed.tableUuid(), -1,
                seed.provider(), seed.scope());
        return new Prepared(intent, plan, seed);
    }

    /** Reserve the exact quarantined name, original journal and sole original metadata slot before provider I/O. */
    public Prepared prepare(ExecutionAnchor owner, UserIdentity actor, String sql, WriteCommitEntry intent,
            Registration registration, SeedCheck sdk) {
        var original = original(intent);
        if (!owner.executionId().equals(intent.queryId()) || !owner.ownerId().equals(intent.ownerId())
                || !owner.ownerIncarnation().equals(intent.ownerIncarnation())
                || owner.fencingToken() != intent.executionFencingToken()
                || !actor.principal().equals(intent.principal()) || intent.state() != WriteCommitState.PENDING
                || !Sha256Digests.sha256Hex(sql).equals(OriginalCreateAuthorizationReceiptCodec.decode(
                        intent.authorizationReceipt().authorizationScope()).statementSha256())) {
            throw new IllegalArgumentException("Initial Iceberg CREATE differs from its live original statement");
        }
        return transaction(c -> {
            AuthorizationTransactionGate.lockMutation(c);
            requireFence(c, owner);
            JdbcStatementAdmission.requireLiveStatement(c, owner, intent.tenantId(), intent.principal(), sql);
            var declaration = requireCatalog(c, original, registration, sdk);
            String schema = JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
            requireNamespace(c, original.plan(), schema);
            requireAbsentPointer(c, original.plan());
            if (JdbcWriteCommitJournal.recordOriginalCreateIntent(c, intent) != WriteCommitState.PENDING) {
                throw new IllegalStateException("Original CREATE is already terminal");
            }
            registration.reserve(c, original);
            var seed = original.seed();
            JdbcWriteReservedObjectRows.reserve(c, new CatalogWriteObjectReservation(UUID.randomUUID(),
                    original.plan(), seed.metadataUri(), seed.wire().length, seed.sha256()));
            requireIsolatedControl(c, original);
            requireFence(c, owner);
            JdbcStatementAdmission.requireLiveStatement(c, owner, intent.tenantId(), intent.principal(), sql);
            return original;
        });
    }

    /** Bind the same original seed and current owner; cannot reserve a different metadata or new slot. */
    public CatalogWriteObjectReservation.Authority bind(ExecutionAnchor owner, Prepared original,
            Registration registration, SeedCheck sdk) {
        return new Bound(owner, original, registration, sdk);
    }

    private final class Bound implements CatalogWriteObjectReservation.Authority {
        private final ExecutionAnchor owner;
        private final Prepared original;
        private final Registration registration;
        private final SeedCheck sdk;

        Bound(ExecutionAnchor owner, Prepared original, Registration registration, SeedCheck sdk) {
            this.owner = Objects.requireNonNull(owner);
            this.original = Objects.requireNonNull(original);
            this.registration = Objects.requireNonNull(registration);
            this.sdk = Objects.requireNonNull(sdk);
        }

        @Override public CatalogWriteObjectReservation.Plan plan() { return original.plan(); }

        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum) {
            if (maximum <= 0 || maximum > 256) throw new IllegalArgumentException("Invalid original slot page");
            return execute(c -> {
                var exact = onlySlot(c, original);
                if (after != null && !after.equals(exact.slot().id())) {
                    throw new IllegalArgumentException("Original CREATE recovery cursor differs from its sole slot");
                }
                return after == null ? List.of(exact) : List.of();
            });
        }

        @Override public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) {
            return execute(c -> {
                var exact = onlySlot(c, original);
                if (exact.state() != CatalogWriteObjectState.RESERVED || !exact.slot().uri().equals(uri)
                        || exact.slot().bytes() != bytes || !Sha256Digests.equalSha256(exact.slot().sha256(), sha256)) {
                    throw new IllegalStateException("Original CREATE cannot submit another metadata object");
                }
                return exact.slot();
            });
        }

        @Override public void start(CatalogWriteObjectReservation slot) {
            executeSlot(slot, c -> {
                JdbcWriteReservedObjectRows.start(c, slot);
                return null;
            });
        }

        @Override public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision revision) {
            slot.requireRevision(revision);
            JdbcObjectAcknowledgement.record(recorded -> execute(c -> {
                requireSlot(c, slot);
                JdbcWriteReservedObjectRows.acknowledge(c, slot, revision);
                return revision;
            }, recorded), () -> acknowledged(slot));
        }

        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) {
            return executeSlot(slot, c -> JdbcWriteReservedObjectRows.acknowledged(c, slot));
        }

        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,
                ExactObjectRevision originalRevision, String observed) {
            return executeSlot(slot, c -> JdbcWriteReservedObjectRows.confirm(c, slot, originalRevision, observed));
        }

        private <T> T executeSlot(CatalogWriteObjectReservation slot, Work<T> action) {
            return execute(c -> {
                requireSlot(c, slot);
                return action.run(c);
            });
        }

        private void requireSlot(Connection c, CatalogWriteObjectReservation slot) throws SQLException {
            if (!onlySlot(c, original).slot().equals(slot)) {
                throw new IllegalArgumentException("Initial Iceberg slot differs from its original seed");
            }
        }

        private <T> T execute(Work<T> action) {
            return execute(action, ignored -> {});
        }

        private <T> T execute(Work<T> action, Consumer<T> recorded) {
            return transaction(c -> {
                AuthorizationTransactionGate.lockMutation(c);
                requireCurrent(c, owner, original, registration, sdk);
                T result = action.run(c);
                requireFence(c, owner);
                recorded.accept(result);
                return result;
            });
        }
    }

    /** Caller must independently reopen the exact provider version and actual SDK empty metadata first. */
    public void finish(ExecutionAnchor owner, Prepared original, CatalogObjectMembership.ExactReceipt receipt,
            Registration registration, SeedCheck sdk) {
        original.seed().requireReceipt(receipt);
        transaction(c -> {
            AuthorizationTransactionGate.lockMutation(c);
            var declaration = requireCurrent(c, owner, original, registration, sdk);
            var actual = onlySlot(c, original);
            if (actual.state() != CatalogWriteObjectState.VERIFIED
                    || !actual.original().orElseThrow().equals(receipt.revision())
                    || !actual.slot().sha256().equals(receipt.sha256())) {
                throw new IllegalStateException("Original CREATE seed lacks its exact verified physical receipt");
            }
            String schema = JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
            requireNamespace(c, original.plan(), schema);
            requireAbsentPointer(c, original.plan());
            try (var insert = c.prepareStatement("""
                    INSERT INTO iceberg_tables (catalog_name,table_namespace,table_name,metadata_location,
                                                previous_metadata_location,iceberg_type)
                    VALUES (?,?,?,?,NULL,'TABLE')
                    """)) {
                address(insert, original.plan());
                insert.setString(4, receipt.uri());
                if (insert.executeUpdate() != 1) throw new IllegalStateException("Initial SDK pointer not installed");
            }
            JdbcWriteCommitJournal.commitOriginalCreate(c, original.intent());
            registration.activate(c, original);
            requireFence(c, owner);
            return null;
        });
    }

    private SourceCatalogDeclaration requireCurrent(Connection c, ExecutionAnchor owner, Prepared original,
            Registration registration, SeedCheck sdk) throws SQLException {
        requireFence(c, owner);
        var actual = JdbcWriteCommitJournal.lockIntent(c, owner.executionId());
        if (!original.plan().executionId().equals(owner.executionId())
                || !actual.commitFingerprint().equals(original.intent().commitFingerprint())
                || actual.state() != WriteCommitState.PENDING
                || owner.fencingToken() < actual.executionFencingToken()
                || owner.fencingToken() == actual.executionFencingToken()
                    && (!owner.ownerId().equals(actual.ownerId())
                        || !owner.ownerIncarnation().equals(actual.ownerIncarnation()))) {
            throw new SecurityException("Initial Iceberg CREATE has no current original pending owner");
        }
        requireIsolatedControl(c, original);
        return requireCatalog(c, original, registration, sdk);
    }

    private SourceCatalogDeclaration requireCatalog(Connection c, Prepared original, Registration registration,
            SeedCheck sdk) throws SQLException {
        var intent = original.intent();
        guard.requireCatalog(c, intent.tenantId());
        JdbcTenantStore.requireTableTenant(c, intent.principal(), intent.tenantId(),
                intent.authorizationReceipt().declaration().table());
        registration.authorize(c, intent);
        var declaration = guard.currentDeclaration(c);
        if (!"iceberg".equals(declaration.provider())) {
            throw new IllegalStateException("Expected original Iceberg SDK deployment");
        }
        sdk.require(declaration, original.seed());
        return declaration;
    }

    private static void requireIsolatedControl(Connection c, Prepared original) throws SQLException {
        var plan = original.plan();
        try (var read = c.prepareStatement("""
                SELECT 1 FROM table_control_registry t
                JOIN table_control_name_reservation n ON n.table_id=t.table_id
                WHERE t.table_id=? AND t.state='QUARANTINED' AND t.ownership_mode='MANAGED'
                  AND t.provenance='CREATED' AND t.metadata_revision=1 AND t.format='ICEBERG'
                  AND t.format_table_uuid=? AND t.format_location=?
                  AND t.catalog_name=? AND t.catalog_incarnation_id=? AND t.catalog_revision=?
                  AND t.schema_name=? AND t.table_name=? AND t.owner_principal=?
                  AND n.catalog_name=t.catalog_name AND n.schema_name=t.schema_name AND n.table_name=t.table_name
                FOR SHARE OF t,n
                """)) {
            read.setObject(1, plan.controlTableId());
            read.setString(2, plan.tableUuid().toString());
            read.setString(3, plan.scope().tableRoot());
            read.setString(4, plan.deployment().catalog());
            read.setString(5, plan.deployment().incarnation());
            read.setLong(6, plan.deployment().revision());
            read.setString(7, plan.schema());
            read.setString(8, plan.table());
            read.setString(9, original.intent().principal());
            try (var rows = read.executeQuery()) {
                if (!rows.next()) throw new SecurityException("Initial Iceberg exact isolated registration is absent");
            }
        }
    }

    private static CatalogWriteObjectReservation.Recorded onlySlot(Connection c, Prepared original)
            throws SQLException {
        var slots = JdbcWriteReservedObjectRows.recoverPage(c, original.plan(), null, 2);
        if (slots.size() != 1) throw new IllegalStateException("Initial Iceberg requires one original metadata slot");
        var exact = slots.get(0);
        if (!exact.slot().uri().equals(original.seed().metadataUri())
                || exact.slot().bytes() != original.seed().wire().length
                || !exact.slot().sha256().equals(original.seed().sha256())) {
            throw new IllegalStateException("Initial Iceberg metadata slot differs from its frozen seed");
        }
        return exact;
    }

    /** Preserve the official JDBC catalog's existing namespace requirement for its ordinary CREATE. */
    private static void requireNamespace(Connection c, CatalogWriteObjectReservation.Plan plan, String sdkSchema)
            throws SQLException {
        // sameCatalog has already matched this exact permanent SDK database/schema.
        try (var relation = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class
                WHERE oid=pg_catalog.to_regclass('iceberg_namespace_properties')
                  AND oid=pg_catalog.to_regclass(pg_catalog.format(
                                      '%I.iceberg_namespace_properties',CAST(? AS text)))
                  AND relkind='r' AND relpersistence='p')
                """)) {
            relation.setString(1, sdkSchema);
            try (var rows = relation.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) {
                    throw new IllegalStateException("Original Iceberg namespace relation differs from the SDK catalog");
                }
            }
        }
        try (var query = c.prepareStatement("""
                SELECT 1 FROM iceberg_tables WHERE catalog_name=? AND table_namespace=?
                UNION ALL
                SELECT 1 FROM iceberg_namespace_properties WHERE catalog_name=? AND namespace=? LIMIT 1
                """)) {
            query.setString(1, plan.deployment().catalog());
            query.setString(2, plan.schema());
            query.setString(3, plan.deployment().catalog());
            query.setString(4, plan.schema());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Original Iceberg CREATE requires its existing SDK namespace");
                }
            }
        }
    }

    private static void requireAbsentPointer(Connection c, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT 1 FROM iceberg_tables WHERE catalog_name=? AND table_namespace=? AND table_name=?
                FOR UPDATE
                """)) {
            address(read, plan);
            try (var rows = read.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Initial Iceberg SDK table name already exists");
            }
        }
    }

    private static void address(java.sql.PreparedStatement statement, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        statement.setString(1, plan.deployment().catalog());
        statement.setString(2, plan.schema());
        statement.setString(3, plan.table());
    }

    private void requireFence(Connection c, ExecutionAnchor owner) throws SQLException {
        fence.requireCurrent(c, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken());
    }

    private <T> T transaction(Work<T> work) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (RuntimeException | SQLException | Error failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Initial Iceberg CREATE transaction outcome is unconfirmed", failure);
        }
    }

    @FunctionalInterface private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }
}
