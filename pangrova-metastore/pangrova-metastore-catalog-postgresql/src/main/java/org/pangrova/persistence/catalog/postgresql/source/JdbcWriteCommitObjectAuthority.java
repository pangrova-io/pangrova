package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.catalog.postgresql.enums.WriteReceiptAdoption;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;

import java.io.IOException;
import java.util.Map;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.List;
import java.util.UUID;

/**
 * Physical write companion of the actual journal and current managed table identity.
 * No external SDK, catalog publication, object deletion or public route.
 */
@Internal
public final class JdbcWriteCommitObjectAuthority {
    private static final int MAX_RECOVERY_PAGE = 256;

    @FunctionalInterface
    public interface SdkPlan {
        /** A null objectUri validates only the immutable plan for durable recovery enumeration. */
        void verify(WriteCommitEntry intent, SourceCatalogDeclaration declaration,
                CatalogWriteObjectReservation.Plan plan, String objectUri);
    }

    @FunctionalInterface
    public interface SdkPublication {
        IcebergCatalogPublication.Evidence verify(WriteCommitEntry intent, SourceCatalogDeclaration declaration,
                CatalogWriteObjectReservation.Plan plan, IcebergCatalogPublication.Request request,
                Map<String, CatalogObjectMembership.Receipt> admitted) throws IOException;
    }

    private static final SdkPublication NO_PUBLICATION = (intent, declaration, plan, request, members) -> {
        throw new UnsupportedOperationException("Exact Iceberg publication SDK is not installed");
    };

    public record Security(ExecutionTransactionFence fence, CurrentModelAuthority models,
            TableControlWriteAuthority tables, SdkPlan sdk, SdkPublication publication) {
        public Security(ExecutionTransactionFence fence, CurrentModelAuthority models,
                TableControlWriteAuthority tables, SdkPlan sdk) {
            this(fence, models, tables, sdk, NO_PUBLICATION);
        }

        public Security {
            Objects.requireNonNull(fence);
            Objects.requireNonNull(models);
            Objects.requireNonNull(tables);
            Objects.requireNonNull(sdk);
            Objects.requireNonNull(publication);
        }
    }

    private final JdbcConnectionSource connections;
    private final SourceCatalogDeployment deployment;
    private final Security security;
    private final JdbcCatalogWriteGuard guard;

    /** Borrows the host's connection source and current publication authorities. */
    public JdbcWriteCommitObjectAuthority(DataSource data, SourceCatalogDeployment deployment, Security security) {
        connections = Objects.requireNonNull(data)::getConnection;
        this.deployment = Objects.requireNonNull(deployment);
        this.security = Objects.requireNonNull(security);
        guard = new JdbcCatalogWriteGuard(deployment, security.models(), security.tables());
    }

    /** Bind the host's original write plan and current execution lease, not a caller-selected storage route. */
    public CatalogWriteObjectReservation.Authority bind(ExecutionAnchor owner,
            CatalogWriteObjectReservation.Plan plan) {
        if (!deployment.equals(plan.deployment()) || !owner.executionId().equals(plan.executionId())) {
            throw new SecurityException("Physical object plan is outside its original execution deployment");
        }
        return new Bound(owner, plan);
    }

    private final class Bound implements CatalogWriteObjectReservation.Authority {
        private final ExecutionAnchor owner;
        private final CatalogWriteObjectReservation.Plan plan;

        private Bound(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan) {
            this.owner = owner;
            this.plan = plan;
        }

        @Override public CatalogWriteObjectReservation.Plan plan() { return plan; }

        @Override
        public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum) {
            if (maximum <= 0 || maximum > MAX_RECOVERY_PAGE) {
                throw new IllegalArgumentException("Invalid physical slot recovery page");
            }
            return authorized(owner, plan, null, false,
                    c -> JdbcWriteReservedObjectRows.recoverPage(c, plan, after, maximum));
        }

        @Override
        public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) {
            var slot = new CatalogWriteObjectReservation(UUID.randomUUID(), plan, uri, bytes, sha256);
            return execute(true, slot, c -> {
                JdbcWriteReservedObjectRows.reserve(c, slot);
                return slot;
            });
        }

        @Override
        public void start(CatalogWriteObjectReservation slot) {
            execute(true, slot, c -> {
                JdbcWriteReservedObjectRows.start(c, slot);
                return null;
            });
        }

        @Override
        public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision original) {
            slot.requireRevision(original);
            JdbcObjectAcknowledgement.record(recorded -> execute(false, slot, c -> {
                JdbcWriteReservedObjectRows.acknowledge(c, slot, original);
                recorded.accept(original);
                return null;
            }), () -> acknowledged(slot));
        }

        @Override
        public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) {
            return execute(false, slot, c -> JdbcWriteReservedObjectRows.acknowledged(c, slot));
        }

        @Override
        public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,
                ExactObjectRevision original, String observed) {
            return execute(false, slot, c -> JdbcWriteReservedObjectRows.confirm(c, slot, original, observed));
        }

        private <T> T execute(boolean admission, CatalogWriteObjectReservation slot, Action<T> action) {
            if (!plan.equals(slot.plan())) throw new SecurityException("Object reservation belongs to another plan");
            return authorized(owner, plan, slot.uri(), admission, action);
        }
    }

    /** Trusted host SDK stage using only the durable original intent and exact storage slots. */
    @FunctionalInterface
    public interface SdkWrite {
        IcebergCatalogPublication.Request prepare(WriteCommitEntry intent, SourceCatalogDeclaration declaration,
                CatalogWriteObjectReservation.Authority authority, String baseUri,
                Map<String, CatalogObjectMembership.Receipt> admitted) throws IOException;
    }

    /** Trusted provider adapter verifies the stored original immutable ACK, never reissues the PUT. */
    @FunctionalInterface
    public interface SdkRecover {
        void verify(CatalogWriteObjectReservation.Authority authority, CatalogWriteObjectReservation slot)
                throws IOException;
    }

    /**
     * Private Worker path. Only original elected journal envelopes can adopt their V156 issued objects;
     * their exact provider versions are independently read back through the same existing V192 authority.
     */
    public NativeWriteFinalization writeIssuedIceberg(ExecutionAnchor owner,
            CatalogWriteObjectReservation.Plan plan, String baseUri, SdkRecover recover, SdkWrite sdk)
            throws IOException {
        Objects.requireNonNull(recover);
        Objects.requireNonNull(sdk);
        requirePublicationSdk();
        List<CatalogWriteObjectReservation.Recorded> adopted = JdbcObjectAcknowledgement.record(
                recorded -> authorizedContext(owner, plan, null, false, (c, intent, declaration) -> {
                    recorded.accept(workers(c, intent, declaration, plan, WriteReceiptAdoption.RECORD));
                    return null;
                }),
                () -> authorizedContext(owner, plan, null, false, (c, intent, declaration) ->
                        workers(c, intent, declaration, plan, WriteReceiptAdoption.OBSERVE)));
        var authority = bind(owner, plan);
        for (var record : adopted) {
            if (record.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                recover.verify(authority, record.slot());
            }
        }
        // A previous SDK preparation may have durably acknowledged its own metadata after the Worker
        // winners were adopted. Independently confirm those existing receipts before the complete-slot gate.
        recoverOriginalAcknowledgements(authority, recover);
        return writeIceberg(owner, plan, baseUri, sdk);
    }

    private List<CatalogWriteObjectReservation.Recorded> workers(Connection c, WriteCommitEntry intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan,
            WriteReceiptAdoption mode) throws SQLException {
        java.util.function.Consumer<String> verify = uri -> security.sdk().verify(intent, declaration, plan, uri);
        return intent.cdcSource() == null ? JdbcIcebergWorkerReceipts.adopt(c, intent, plan, verify, mode)
                : JdbcIcebergCdcWorkerReceipts.adopt(c, intent, plan, verify, mode);
    }

    /** Exact empty CDC result, using the original catalog/authorization/fence transaction and no provider mutation. */
    public void commitEmptyIssuedIcebergCdc(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan,
            String baseUri, SdkPlan verifyEmpty) {
        Objects.requireNonNull(verifyEmpty);
        authorizedContext(owner, plan, null, false, (c, intent, declaration) -> {
            verifyEmpty.verify(intent, declaration, plan, null);
            JdbcIcebergCatalogPublication.commitEmptyCdc(c, intent, declaration, plan, baseUri);
            return null;
        });
    }

    /** Exact zero-row ordinary APPEND, using only the original catalog/fence transaction. */
    public void commitEmptyIssuedIcebergAppend(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan,
            String baseUri, SdkPlan verifyEmpty) {
        Objects.requireNonNull(verifyEmpty);
        authorizedContext(owner, plan, null, false, (c, intent, declaration) -> {
            verifyEmpty.verify(intent, declaration, plan, null);
            JdbcIcebergCatalogPublication.commitEmptyAppend(c, intent, declaration, plan, baseUri);
            return null;
        });
    }

    private static void recoverOriginalAcknowledgements(CatalogWriteObjectReservation.Authority authority,
            SdkRecover recover) throws IOException {
        UUID after = null;
        int seen = 0;
        while (true) {
            var page = authority.recoverPage(after, MAX_RECOVERY_PAGE);
            if (page.isEmpty()) return;
            seen = Math.addExact(seen, page.size());
            if (page.size() > MAX_RECOVERY_PAGE || seen > IcebergCatalogPublication.MAX_MEMBERS) {
                throw new IllegalStateException("Original Iceberg write recovery exceeds its inventory bound");
            }
            for (var original : page) {
                // The durable original owner rechecks authority and immutable revision on every confirmation.
                // RESERVED and STARTED are not completed here; originalWrite still requires all slots verified.
                if (original.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                    recover.verify(authority, original.slot());
                }
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    /**
     * Private coordinator write: derive the exact SDK stage from the durable winning intent,
     * then enter the same V194 catalog decision. No caller-supplied fragments or candidate metadata.
     */
    public NativeWriteFinalization writeIceberg(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan,
            String baseUri, SdkWrite sdk) throws IOException {
        Objects.requireNonNull(baseUri);
        Objects.requireNonNull(sdk);
        requirePublicationSdk();
        var input = authorizedContext(owner, plan, null, false, (c, intent, declaration) ->
                new WriteInvocation(intent, declaration,
                        JdbcIcebergCatalogPublication.originalWrite(c, intent, declaration, plan, baseUri)));
        if (input.original().accepted() != null) return input.original().accepted().writeOutcome();
        var candidate = sdk.prepare(input.intent(), input.declaration(), bind(owner, plan),
                baseUri, input.original().receipts());
        if (!baseUri.equals(candidate.baseMetadataUri())) {
            throw new IllegalArgumentException("Iceberg candidate differs from its original metadata base");
        }
        return publishIceberg(owner, plan, candidate);
    }

    private record WriteInvocation(WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            JdbcIcebergCatalogPublication.WriteInput original) {}

    private void requirePublicationSdk() {
        if (security.publication() == NO_PUBLICATION) {
            throw new UnsupportedOperationException("Exact Iceberg publication SDK is not installed");
        }
    }

    /**
     * Private same-PG SDK pointer cohort. Verify outside database locks; reauthorize, re-read the immutable
     * slots and compare-and-set the actual catalog pointer together with the original journal.
     */
    public NativeWriteFinalization publishIceberg(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan,
            IcebergCatalogPublication.Request request) throws IOException {
        Objects.requireNonNull(request);
        requirePublicationSdk();
        var verifiedInput = authorizedContext(owner, plan, null, false, (c, intent, declaration) ->
                new PublicationInput(intent, declaration,
                        JdbcIcebergCatalogPublication.prepare(c, intent, declaration, plan, request)));
        if (verifiedInput.prepared().replay() != null) return verifiedInput.prepared().replay();
        var evidence = security.publication().verify(verifiedInput.intent(), verifiedInput.declaration(),
                plan, request, verifiedInput.prepared().receipts());
        return authorizedContext(owner, plan, null, false, (c, intent, declaration) -> {
            var current = JdbcIcebergCatalogPublication.prepare(c, intent, declaration, plan, request);
            if (current.replay() != null) return current.replay();
            if (!current.equals(verifiedInput.prepared())) {
                throw new IllegalStateException("Iceberg durable publication inventory changed");
            }
            return JdbcIcebergCatalogPublication.publish(c, intent, plan, current, evidence);
        });
    }

    private record PublicationInput(WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            JdbcIcebergCatalogPublication.Prepared prepared) {}

    @FunctionalInterface
    private interface ContextAction<T> {
        T run(Connection connection, WriteCommitEntry intent, SourceCatalogDeclaration declaration)
                throws SQLException;
    }

    @FunctionalInterface
    private interface Action<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T authorized(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan, String uri,
            boolean admission, Action<T> action) {
        return authorizedContext(owner, plan, uri, admission, (c, i, d) -> action.run(c));
    }

    private <T> T authorizedContext(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan plan, String uri,
            boolean admission, ContextAction<T> action) {
        if (!deployment.equals(plan.deployment()) || !owner.executionId().equals(plan.executionId())) {
            throw new SecurityException("Physical object authority differs from its original execution deployment");
        }
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                fence(connection, owner);
                var intent = JdbcWriteCommitJournal.lockIntent(connection, owner.executionId());
                requireIntent(owner, plan, intent);
                guard.requireWriteAuthority(connection, intent);
                guard.requireCatalog(connection, intent.tenantId());
                requireManagedTable(connection, plan);
                var declaration = guard.currentDeclaration(connection);
                security.sdk().verify(intent, declaration, plan, uri);
                if (admission) requireAdmission(connection, intent);
                T value = action.run(connection, intent, declaration);
                fence(connection, owner);
                connection.commit();
                return value;
            } catch (RuntimeException | SQLException failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Physical write reservation transaction is unconfirmed", failure);
        }
    }

    private void fence(Connection connection, ExecutionAnchor owner) throws SQLException {
        security.fence().requireCurrent(connection, owner.executionId(), owner.ownerId(),
                owner.ownerIncarnation(), owner.fencingToken());
    }

    private static void requireIntent(ExecutionAnchor owner, CatalogWriteObjectReservation.Plan p,
            WriteCommitEntry i) {
        boolean original = i.ownerId() != null && i.executionFencingToken() > 0
                && (owner.fencingToken() > i.executionFencingToken()
                    || (owner.fencingToken() == i.executionFencingToken()
                        && owner.ownerId().equals(i.ownerId())
                        && owner.ownerIncarnation().equals(i.ownerIncarnation())));
        if (!original || !p.executionId().equals(i.queryId())
                || !Sha256Digests.equalSha256(p.fingerprint(), i.commitFingerprint())
                || !p.tenant().equals(i.tenantId()) || !p.deployment().catalog().equals(i.catalogName())
                || !p.qualifiedTable().equals(i.tableName()) || p.baseSnapshot() != i.baseSnapshotId()) {
            throw new SecurityException("Physical object reservation differs from the original write intent");
        }
    }

    private static void requireAdmission(Connection c, WriteCommitEntry intent) throws SQLException {
        if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
            throw new IllegalStateException("Physical write admission is already sealed");
        }
        // lockIntent already holds this exact row. No new physical submission may enter after the logical gate.
        try (var read = c.prepareStatement("SELECT publication_started FROM write_commit_journal "
                + "WHERE query_id=? AND commit_fingerprint=?")) {
            read.setString(1, intent.queryId());
            read.setString(2, intent.commitFingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next() || row.getBoolean(1)) {
                    throw new IllegalStateException("Physical write admission is sealed");
                }
            }
        }
    }

    static void requireManagedTable(Connection c, CatalogWriteObjectReservation.Plan p) throws SQLException {
        try (var read = c.prepareStatement("SELECT * FROM table_control_registry WHERE table_id=? FOR SHARE")) {
            read.setObject(1, p.controlTableId());
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesTable(row, p)) {
                    throw new SecurityException("Physical reservation has no current exact managed table identity");
                }
            }
        }
    }

    private static boolean matchesTable(ResultSet row, CatalogWriteObjectReservation.Plan p) throws SQLException {
        return "ACTIVE".equals(row.getString("state")) && "MANAGED".equals(row.getString("ownership_mode"))
                && "ICEBERG".equals(row.getString("format")) // This first cohort is explicitly private Iceberg v2.
                && p.tableUuid().toString().equals(row.getString("format_table_uuid"))
                && p.scope().tableRoot().equals(row.getString("format_location"))
                && p.deployment().catalog().equals(row.getString("catalog_name"))
                && p.deployment().incarnation().equals(row.getString("catalog_incarnation_id"))
                && p.deployment().revision() == row.getLong("catalog_revision")
                && p.schema().equals(row.getString("schema_name")) && p.table().equals(row.getString("table_name"));
    }
}
