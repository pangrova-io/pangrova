package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.query.postgresql.state.JdbcStatementAdmission;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import javax.sql.DataSource;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;

/** Internal, single-writer-path backend: the locked database head IS the visible catalog pointer.
 * No external/FS catalog mirrors, implicit registration, provider client, public route or physical GC.
 */
@org.pangrova.common.api.annotation.Internal
public final class JdbcPaimonCatalogAuthority {
    public interface SdkTarget {
        void verify(PaimonCatalogFormat.JournalIntent intent, PaimonCatalogProposal request,
                SourceCatalogDeclaration expected, long schemaId, String schemaFingerprint,
                Optional<PaimonAcceptedRequest> originalParent);
    }

    @FunctionalInterface public interface SdkPlan {
        void verify(PaimonCatalogFormat.JournalIntent intent, SourceCatalogDeclaration declaration,
                Root root, UUID revision, long snapshot);
    }

    public record Security(ExecutionTransactionFence fence, CurrentModelAuthority models,
            TableControlWriteAuthority tables, SdkTarget sdk, SdkPlan plan) {
        public Security(ExecutionTransactionFence fence, CurrentModelAuthority models,
                TableControlWriteAuthority tables, SdkTarget sdk) {
            this(fence, models, tables, sdk, (intent, declaration, root, revision, snapshot) -> {
                throw new SecurityException("No Paimon original-plan verifier installed");
            });
        }

        public Security {
            Objects.requireNonNull(fence);
            Objects.requireNonNull(models);
            Objects.requireNonNull(tables);
            Objects.requireNonNull(sdk);
            Objects.requireNonNull(plan);
        }
    }

    private final JdbcConnectionSource connections;
    private final SourceCatalogDeployment deployment;
    private final Security security;
    private final JdbcCatalogWriteGuard guard;
    private final JdbcPaimonCatalogSelection selection;

    /** Borrows the database pool and the authorities from the trusted catalog assembly. */
    public JdbcPaimonCatalogAuthority(DataSource data, SourceCatalogDeployment deployment, Security security) {
        this.connections = Objects.requireNonNull(data)::getConnection;
        this.deployment = Objects.requireNonNull(deployment);
        this.security = Objects.requireNonNull(security);
        this.guard = new JdbcCatalogWriteGuard(deployment, security.models(), security.tables());
        this.selection = new JdbcPaimonCatalogSelection(data, deployment);
    }

    /** Borrow the same original authenticated execution across all three SDK authority ports. */
    public PaimonAppendAuthority session(ExecutionAnchor owner) {
        var session = new OriginalSession(Objects.requireNonNull(owner));
        return new PaimonAppendAuthority(session, session, session);
    }

    private final class OriginalSession
            implements PaimonAppendAuthority.Parent, PaimonAppendAuthority.Reservations,
                    PaimonAppendAuthority.Preparations {
        private final ExecutionAnchor owner;

        private OriginalSession(ExecutionAnchor owner) {
            this.owner = owner;
        }

        @Override public Optional<PaimonAcceptedRequest> load(PaimonStagedObject.Plan plan) {
            return originalAppendParent(owner, plan.root(), plan.parentRevision(), plan.parentSnapshot());
        }

        @Override public List<CatalogObjectMembership.Receipt> members(PaimonStagedObject.Plan plan,
                PaimonRetainedPublication accepted) {
            return originalAppendMembers(owner, plan, accepted);
        }

        @Override public void requireUnissuedRows(PaimonStagedObject.Plan plan) {
            authorized(owner, (c, intent) -> {
                requireActiveStage(c, owner, plan, intent);
                JdbcPaimonWorkerReceipts.requireUnissuedRows(intent);
                return null;
            });
        }

        @Override public java.util.List<PaimonAppendAuthority.IssuedObject> adoptOriginalWorkers(
                PaimonStagedObject.Plan plan) {
            return JdbcPaimonCatalogAuthority.this.adoptOriginalWorkers(owner, plan);
        }

        @Override public java.util.List<PaimonAppendAuthority.IssuedFixedBatch> adoptOriginalFixedWorkers(
                PaimonStagedObject.Plan plan) {
            return JdbcPaimonCatalogAuthority.this.adoptOriginalFixedWorkers(owner, plan);
        }

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha) {
            return reserveStage(owner, plan, uri, bytes, sha);
        }

        @Override public void start(PaimonStagedObject slot) {
            beginStage(owner, slot);
        }

        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            acknowledgeStage(owner, slot, revision);
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            return observedStage(owner, slot);
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision,
                String digest) {
            return confirmStage(owner, slot, revision, digest);
        }

        @Override public Optional<PaimonCatalogProposal> restore() {
            return preparedForReplay(owner);
        }

        @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts) {
            prepare(owner, proposal, receipts.iterator());
        }
    }

    private static PaimonCatalogFormat.JournalIntent project(WriteCommitEntry intent) {
        return new PaimonCatalogFormat.JournalIntent(intent.tableName(), intent.writeMode(), intent.baseSnapshotId(),
                intent.writeOutputBinding(), intent.commitFingerprint(),
                intent.copyFile() == null && intent.cdcSource() == null);
    }

    @FunctionalInterface public interface ScopeCheck {
        void require(SourceCatalogDeclaration declaration, Root root);
    }

    /** The host lends its current CREATE privilege evaluator and installed stable registration writer. */
    public interface InitialRegistration {
        void authorize(Connection connection, Root root, UserIdentity actor) throws SQLException;
        void register(Connection connection, Root root, UserIdentity actor) throws SQLException;
    }

    /** Atomically enrolls the exact admitted CREATE, fresh root, immutable seed and stable table registration. */
    public UUID createInitial(ExecutionAnchor owner, UserIdentity actor, String sql, Root root,
            PaimonInitialSchema seed, ScopeCheck scope, InitialRegistration registration) {
        Objects.requireNonNull(owner);
        Objects.requireNonNull(actor);
        Objects.requireNonNull(scope);
        Objects.requireNonNull(registration);
        String tableRoot = root.scope().tableRoot();
        StorageObjectScope.object(URI.create(tableRoot).getScheme(),
                tableRoot, seed.objectUri());
        if (!deployment.equals(root.deployment()) || root.schemaId() != 0
                || !root.schemaFingerprint().equals(seed.fingerprint())) {
            throw new IllegalArgumentException("Paimon initial definition differs from this catalog");
        }
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockMutation(connection);
                fence(connection, owner);
                JdbcStatementAdmission.requireLiveStatement(connection, owner, root.tenant(), actor.principal(), sql);
                guard.requireCatalog(connection, root.tenant());
                JdbcTenantStore.requireTableTenant(connection, actor.principal(), root.tenant(),
                        new QualifiedTableName(deployment.catalog(), root.schema(), root.table()));
                var declaration = guard.currentDeclaration(connection);
                if (!ConnectorFormat.PAIMON.connectorId().equals(declaration.provider())) {
                    throw new IllegalStateException("Expected the authoritative Paimon deployment");
                }
                scope.require(declaration, root);
                registration.authorize(connection, root, actor);
                JdbcPaimonInitialSchemas.requireFreshName(connection, root);
                UUID revision = UUID.randomUUID();
                JdbcPaimonInitialSchemas.create(connection, root, revision, seed);
                registration.register(connection, root, actor);
                fence(connection, owner);
                JdbcStatementAdmission.requireLiveStatement(connection, owner, root.tenant(), actor.principal(), sql);
                connection.commit();
                return revision;
            } catch (RuntimeException | SQLException | Error failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Paimon initial declaration transaction outcome is unconfirmed", failure);
        }
    }

    public record PlanningInput(Root root, UUID revision, long snapshot, PaimonInitialSchema seed,
            SourceCatalogDeclaration declaration) {}

    @FunctionalInterface
    public interface UnpublishedAddition {
        void authorize(Connection connection) throws SQLException;
    }

    /** Revalidate the statement, deployment, current grant and physical name reservation in the same transaction. */
    public void evolveUnpublished(ExecutionAnchor owner, UserIdentity actor, String sql,
            org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.table.TableIdentity identity, PlanningInput planned,
            PaimonInitialSchema next, UnpublishedAddition addition) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockMutation(c);
                fence(c, owner);
                JdbcStatementAdmission.requireLiveStatement(c, owner, key.tenant(), actor.principal(), sql);
                guard.requireCatalog(c, key.tenant());
                var declaration = guard.currentDeclaration(c);
                JdbcTenantStore.requireTableTenant(c, actor.principal(), key.tenant(),
                        new QualifiedTableName(deployment.catalog(), key.table().schema(), key.table().table()));
                var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(),
                        UUID.fromString(identity.formatTableUuid()), true);
                var root = head.root();
                if (head.snapshot() == 0) {
                    var selected = selection.initial(c, key, declaration).orElseThrow();
                    if (!selected.root().equals(root) || !selected.revision().equals(head.revision())
                            || !selected.seed().equals(head.seed())) {
                        throw new SecurityException("Paimon ADD COLUMN differs from its empty declaration");
                    }
                } else {
                    var selected = selection.select(c, key, java.util.OptionalLong.empty(), declaration).orElseThrow();
                    var published = selected.publication();
                    if (!published.root().equals(root) || !published.revision().equals(head.revision())
                            || published.snapshot() != head.snapshot() || !selected.seed().equals(head.seed())) {
                        throw new SecurityException("Paimon ADD COLUMN differs from its original publication");
                    }
                }
                if (!ConnectorFormat.PAIMON.connectorId().equals(declaration.provider())
                        || !ConnectorFormat.PAIMON.formatName().equals(identity.format())
                        || !"s3".equals(URI.create(root.scope().tableRoot()).getScheme())
                        || !root.scope().tableRoot().equals(identity.location())
                        || !root.schemaFingerprint().equals(identity.schemaFingerprint()) || root.schemaId() != 0
                        || !planned.equals(new PlanningInput(root, head.revision(), head.snapshot(),
                                head.seed(), declaration))) {
                    throw new SecurityException("Paimon ADD COLUMN target differs from the admitted head");
                }
                addition.authorize(c);
                JdbcPaimonInitialSchemas.advance(c, head, owner.executionId(), actor.principal(), next);
                fence(c, owner);
                JdbcStatementAdmission.requireLiveStatement(c, owner, key.tenant(), actor.principal(), sql);
                c.commit();
            } catch (RuntimeException | SQLException | Error failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Paimon schema transaction outcome is unconfirmed", failure);
        }
    }

    /** Exact metadata observation after trusted planner admission, without opening a provider or mutable catalog. */
    public PlanningInput planningInput(String tenant, UUID table) {
        return readMetadata(tenant, (connection, declaration) -> {
            var head = JdbcPaimonInitialSchemas.head(connection, deployment, tenant, table, false);
            return new PlanningInput(head.root(), head.revision(), head.snapshot(), head.seed(), declaration);
        });
    }

    public record AppendPlanningInput(org.pangrova.protocol.catalog.PaimonAppendSelection selection,
            SourceCatalogDeclaration declaration) {}

    /** Plan on one exact catalog-owned revision and its immutable accepted closure; no later latest lookup. */
    public AppendPlanningInput planAppendInput(String tenant, UUID table) {
        return readMetadata(tenant, (connection, declaration) -> {
            var head = JdbcPaimonInitialSchemas.head(connection, deployment, tenant, table, false);
            Optional<PaimonRetainedPublication> parent = Optional.empty();
            var prior = head.seed();
            if (head.snapshot() > 0) {
                var accepted = JdbcPaimonAcceptedRequests.appendParent(connection, head.root(),
                        head.revision(), head.snapshot());
                prior = JdbcPaimonInitialSchemas.acceptedSeed(connection, accepted);
                if (head.root().equals(accepted.root()) && !prior.equals(head.seed())) {
                    throw new IllegalStateException("Paimon append differs from the selected SDK declaration");
                }
                parent = Optional.of(accepted);
            }
            var appendSelection = new org.pangrova.protocol.catalog.PaimonAppendSelection(
                    head.root(), head.revision(), head.snapshot(), head.seed(), parent, prior.sha256());
            return new AppendPlanningInput(appendSelection, declaration);
        });
    }

    public record SelectedMetadata(PaimonRetainedPublication publication, PaimonInitialSchema seed,
            SourceCatalogDeclaration declaration) {}

    /**
     * Metadata only after trusted source authorization: exact accepted revision and SDK seed, no owner or row access.
     */
    public SelectedMetadata observeExactMetadata(String tenant, String schema, String table, long snapshot) {
        if (snapshot <= 0 || schema == null || schema.isBlank() || table == null || table.isBlank()) {
            throw new IllegalArgumentException("Invalid exact Paimon metadata selector");
        }
        return readMetadata(tenant, (connection, declaration) -> {
            var root = JdbcPaimonInitialSchemas.namedHead(connection, deployment, tenant, schema, table);
            var publication = JdbcPaimonAcceptedRequests.requireSnapshot(connection, root.root(), snapshot);
            var seed = JdbcPaimonInitialSchemas.acceptedSeed(connection, publication);
            if (snapshot == root.snapshot() && !root.root().followsOriginal(publication.root())
                    && !root.seed().equals(seed)) {
                throw new IllegalStateException("Paimon current SDK declaration differs from the admitted head");
            }
            return new SelectedMetadata(publication, seed, declaration);
        });
    }

    @FunctionalInterface
    private interface MetadataObservation<T> {
        T observe(Connection connection, SourceCatalogDeclaration declaration) throws SQLException;
    }

    private <T> T readMetadata(String tenant, MetadataObservation<T> observation) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                guard.requireCatalog(connection, tenant);
                var result = observation.observe(connection, guard.currentDeclaration(connection));
                connection.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe authoritative Paimon planning input", failure);
        }
    }

    public record AppendInput(PaimonStagedObject.Plan plan, PaimonInitialSchema seed,
            PaimonCatalogFormat.JournalIntent intent, boolean replay, Optional<PaimonAcceptedRequest> originalParent) {}

    /** Derive the original pending or frozen plan from the locked journal and exclusive catalog head. */
    public AppendInput appendInput(ExecutionAnchor owner, UUID table) {
        return authorized(owner, (c, intent) -> {
            var replay = JdbcPaimonCatalogRequests.frozen(c, intent);
            var head = JdbcPaimonInitialSchemas.head(c, deployment, intent.tenantId(), table, true);
            var root = head.root();
            var revision = head.revision();
            var seed = head.seed();
            long snapshot = head.snapshot();
            if (replay.isPresent()) {
                var proposal = replay.orElseThrow().proposal();
                if (!proposal.tableUuid().equals(table)) {
                    throw new SecurityException("Paimon replay belongs to another table");
                }
                requireReplay(c, owner, intent, proposal);
                if (intent.state() == WriteCommitState.COMMITTED && root.schemaId() == 1) {
                    var original = committedTarget(c, root, proposal);
                    root = original.root();
                    seed = JdbcPaimonInitialSchemas.acceptedSeed(c, original);
                }
                revision = proposal.parentRevision();
                snapshot = proposal.parentSnapshot();
            } else {
                requireOriginalParent(c, owner, root, revision, snapshot, intent);
            }
            return new AppendInput(new PaimonStagedObject.Plan(root, revision, snapshot,
                    intent.commitFingerprint()), seed, project(intent), replay.isPresent(),
                    acceptedOriginalParent(c, root, revision, snapshot));
        });
    }

    /** Complete every elected zero-row APPEND receipt under the existing exact original Paimon owner. */
    public void finishEmptyAppend(ExecutionAnchor owner, UUID table) {
        authorized(owner, (c, intent) -> {
            var fragments = intent.fragments();
            if (!"INSERT".equals(intent.writeMode()) || !admittedOwner(owner, intent)
                    || intent.baseSnapshotId() < -1
                    || intent.publication() != null || intent.state() == WriteCommitState.ABORTED
                    || fragments.isEmpty() || !fragments.stream().allMatch(
                            org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt::isEnvelope)) {
                throw new IllegalStateException("No exact original fenced empty Paimon APPEND");
            }
            var head = JdbcPaimonInitialSchemas.head(c, deployment, intent.tenantId(), table, true);
            var root = head.root();
            var receipt = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.decode(fragments.get(0));
            var revision = receipt.parentRevision();
            long snapshot = intent.baseSnapshotId() < 0 ? 0 : intent.baseSnapshotId();
            var plan = new PaimonStagedObject.Plan(root, revision, snapshot, intent.commitFingerprint());
            requireOriginalPlan(owner, root, snapshot, intent);
            security.plan().verify(project(intent), guard.currentDeclaration(c), root, revision, snapshot);
            if (snapshot > 0) JdbcPaimonAcceptedRequests.appendParent(c, root, revision, snapshot);
            JdbcPaimonWorkerReceipts.requireEmptyAppend(c, intent, plan);
            if (intent.state() == WriteCommitState.COMMITTED) return null;
            requireOriginalParent(c, owner, root, revision, snapshot, intent);
            JdbcWriteCommitJournal.commitOriginalAppendNoChange(c, intent);
            return null;
        });
    }

    /** Completes a zero-effect original DELETE in its existing journal without publishing any new snapshot. */
    public void finishEmptyMutation(ExecutionAnchor owner, UUID table) {
        authorized(owner, (c, intent) -> {
            if (!java.util.List.of("DELETE", "MERGE").contains(intent.writeMode()) || intent.baseSnapshotId() <= 0
                    || !sameOwner(owner, intent) || owner.fencingToken() != intent.executionFencingToken()
                    || intent.publication() != null || intent.state() == WriteCommitState.ABORTED) {
                throw new IllegalStateException("No original fenced zero-effect Paimon DELETE");
            }
            var head = JdbcPaimonInitialSchemas.head(c, deployment, intent.tenantId(), table, true);
            var root = head.root();
            var parent = JdbcPaimonAcceptedRequests.requireSnapshot(c, root, intent.baseSnapshotId());
            var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshot(),
                    intent.commitFingerprint());
            requireOriginalPlan(owner, root, parent.snapshot(), intent);
            security.plan().verify(project(intent), guard.currentDeclaration(c), root,
                    parent.revision(), parent.snapshot());
            JdbcPaimonWorkerReceipts.requireEmptyMutation(c, intent, plan);
            if (intent.state() == WriteCommitState.COMMITTED) return null;
            requireOriginalParent(c, owner, root, parent.revision(), parent.snapshot(), intent);
            try (var terminal = c.prepareStatement("UPDATE write_commit_journal SET state='COMMITTED' "
                    + "WHERE query_id=? AND commit_fingerprint=? AND state='PENDING' AND published_version IS NULL "
                    + "AND manifest_sha256 IS NULL")) {
                terminal.setString(1, intent.queryId());
                terminal.setString(2, intent.commitFingerprint());
                if (terminal.executeUpdate() != 1) throw new IllegalStateException("Original DELETE terminal changed");
            }
            return null;
        });
    }

    /** Recover the exact accepted publication of this write, even if the live head advanced before return. */
    public PaimonRetainedPublication committedPublication(ExecutionAnchor owner, PaimonStagedObject.Plan plan) {
        return authorized(owner, (c, intent) -> {
            requireStageIntent(plan, intent);
            var frozen = JdbcPaimonCatalogRequests.frozen(c, intent).orElseThrow(
                    () -> new IllegalStateException("Paimon publication has no sealed prepare"));
            var proposal = frozen.proposal();
            requireReplay(c, owner, intent, proposal);
            if (intent.state() != WriteCommitState.COMMITTED || !proposal.tableUuid().equals(plan.root().tableUuid())
                    || !proposal.parentRevision().equals(plan.parentRevision())
                    || proposal.parentSnapshot() != plan.parentSnapshot()) {
                throw new IllegalStateException("Paimon original append has not been accepted");
            }
            return JdbcPaimonCatalogPublications.requireAccepted(c, plan);
        });
    }

    /** Only trusted format prepare may supply a closure; rows are re-hashed while being retained. */
    public void prepare(ExecutionAnchor owner, PaimonCatalogProposal p,
            Iterator<CatalogObjectMembership.Receipt> rows) {
        transact(owner, p, (connection, intent, current) -> {
            if (intent.state() == WriteCommitState.ABORTED) throw new IllegalStateException("Aborted Paimon write");
            if (prepared(connection, p)) {
                JdbcPaimonCatalogMembers.verify(p, rows);
                return;
            }
            requireWritable(intent, current);
            try (var insert = connection.prepareStatement("INSERT INTO paimon_catalog_preparations "
                    + "(fingerprint,table_uuid,branch,parent_revision,parent_snapshot,request_digest,request_wire,"
                    + "membership_digest) VALUES(?,?,?,?,?,?,?,?)")) {
                insert.setString(1, p.fingerprint());
                insert.setObject(2, p.tableUuid());
                insert.setString(3, p.branch());
                insert.setObject(4, p.parentRevision());
                insert.setLong(5, p.parentSnapshot());
                insert.setBytes(6, hex(p.requestDigest()));
                insert.setBytes(7, p.requestWire());
                insert.setBytes(8, hex(p.membershipDigest()));
                insert.executeUpdate();
            }
            JdbcPaimonCatalogMembers.retain(connection, p, rows);
            JdbcPaimonStagedObjects.requireProvenance(connection, p);
            JdbcPaimonWorkerReceipts.requireVerified(connection, intent, p);
            JdbcPaimonInitialSchemas.verifyIfEnrolled(connection, p);
        });
    }

    /** Frozen prepared bytes, membership, head and journal outcome are one durable decision. */
    public void publish(ExecutionAnchor owner, PaimonCatalogProposal p) {
        transact(owner, p, (connection, intent, current) -> {
            if (!publish(connection, intent, p, current)) throw new IllegalStateException("Stale Paimon head");
        });
    }

    /**
     * Trusted host supplies the authenticated execution, never selected from the REST body. Only the digest
     * and addressed table come from the SDK. All parent/closure fields are recovered from immutable prepare.
     * False is reserved for a genuine competing parent on an otherwise valid, still-pending write.
     */
    public boolean publishPrepared(ExecutionAnchor owner, PaimonCatalogCommit incoming) {
        Objects.requireNonNull(incoming);
        return transact(owner, (connection, intent) -> JdbcPaimonCatalogRequests.resolve(connection, intent, incoming),
                (connection, intent, proposal, current) -> publish(connection, intent, proposal, current));
    }

    private static boolean publish(Connection connection, WriteCommitEntry intent, PaimonCatalogProposal p,
            boolean current) throws SQLException {
        if (!prepared(connection, p)) throw new IllegalStateException("No authoritative Paimon prepare");
        var proof = committed(p);
        if (JdbcPaimonCatalogPublications.accepted(connection, p)) {
            if (!proof.equals(intent.publication()) || intent.state() != WriteCommitState.COMMITTED) {
                throw new IllegalStateException("Catalog and journal disagree on Paimon publication");
            }
            return true;
        }
        if (!current && intent.state() == WriteCommitState.PENDING && intent.publication() == null) return false;
        requireWritable(intent, current);
        JdbcPaimonCatalogPublications.insertSuccessor(connection, p, proof.publishedVersion());
        JdbcWriteCommitJournal.commitPublication(connection, intent, proof);
        return true;
    }

    /** Same authority and CAS lock as publish; an exclusive, prepared, never-accepted claim may be aborted. */
    public void abort(ExecutionAnchor owner, PaimonCatalogProposal p) {
        transact(owner, p, (connection, intent, current) -> {
            if (JdbcPaimonCatalogPublications.accepted(connection, p)) {
                throw new IllegalStateException("Cannot abort a published Paimon snapshot");
            }
            if (!prepared(connection, p)) throw new IllegalStateException("No authoritative Paimon prepare");
            JdbcWriteCommitJournal.abortIntent(connection, intent);
        });
    }

    private void transact(ExecutionAnchor owner, PaimonCatalogProposal request, Action action) {
        transact(owner, (connection, intent) -> request, (connection, intent, proposal, current) -> {
            action.execute(connection, intent, current);
            return null;
        });
    }

    private <T> T transact(ExecutionAnchor owner, Resolver resolver, Decision<T> decision) {
        return authorized(owner, (connection, intent) -> {
            var request = resolver.resolve(connection, intent);
            requireIntent(owner, request, intent);
            return decision.decide(connection, intent, request, lockHead(connection, request, intent));
        });
    }

    private static NativeWriteFinalization committed(PaimonCatalogProposal p) {
        return new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                p.parentSnapshot() + 1, hex(p.requestDigest()));
    }

    /** Only the current pending writer can resolve its original parent; no newer catalog or filesystem head. */
    public java.util.Optional<PaimonAcceptedRequest> originalAppendParent(ExecutionAnchor owner, Root root,
            UUID plannedRevision, long plannedSnapshot) {
        Objects.requireNonNull(root);
        Objects.requireNonNull(plannedRevision);
        return authorized(owner, (c, intent) -> {
            requireOriginalParent(c, owner, root, plannedRevision, plannedSnapshot, intent);
            if (plannedSnapshot == 0) return java.util.Optional.empty();
            var accepted = JdbcPaimonAcceptedRequests.appendParent(c, root, plannedRevision, plannedSnapshot);
            return java.util.Optional.of(JdbcPaimonAcceptedRequests.accepted(c, accepted));
        });
    }

    /** Read the exact original parent's bounded immutable membership under the same current writer authority. */
    public java.util.List<CatalogObjectMembership.Receipt> originalAppendMembers(ExecutionAnchor owner,
            PaimonStagedObject.Plan plan, PaimonRetainedPublication accepted) {
        final int pageSize = 256;
        Objects.requireNonNull(accepted);
        return stage(owner, plan, c -> {
            if (accepted.snapshot() != plan.parentSnapshot() || !accepted.revision().equals(plan.parentRevision())
                    || accepted.memberCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                    || !accepted.equals(JdbcPaimonAcceptedRequests.appendParent(c, plan.root(),
                            plan.parentRevision(), plan.parentSnapshot()))) {
                throw new SecurityException("Paimon parent membership differs from the original append");
            }
            var selected = new java.util.ArrayList<CatalogObjectMembership.Receipt>();
            long used = 0;
            while (selected.size() < accepted.memberCount()) {
                var page = JdbcPaimonAcceptedRequests.members(c, accepted, selected.size(), pageSize);
                for (var object : page) {
                    used += PaimonRetainedPublication.sdkIdentityBytes(object);
                    if (used > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES) {
                        throw new IllegalStateException("Paimon parent inventory exceeds budget");
                    }
                    selected.add(object);
                }
            }
            return java.util.List.copyOf(selected);
        });
    }

    /** Adopt only elected original Worker acknowledgements; existing V183 slots own independent verification. */
    public java.util.List<PaimonAppendAuthority.IssuedObject> adoptOriginalWorkers(ExecutionAnchor owner,
            PaimonStagedObject.Plan plan) {
        return authorized(owner, (c, intent) -> {
            requireActiveStage(c, owner, plan, intent);
            return JdbcPaimonWorkerReceipts.adopt(c, intent, plan);
        });
    }

    /** Exact multi-output adoption uses the same current original execution and per-slot provider authority. */
    public java.util.List<PaimonAppendAuthority.IssuedFixedBatch> adoptOriginalFixedWorkers(
            ExecutionAnchor owner, PaimonStagedObject.Plan plan) {
        return authorized(owner, (c, intent) -> {
            requireActiveStage(c, owner, plan, intent);
            return JdbcPaimonWorkerReceipts.adoptFixed(c, intent, plan);
        });
    }

    /** Reserve one SDK-generated name, before any physical submission. No reusable allocation or namespace override. */
    public PaimonStagedObject reserveStage(ExecutionAnchor owner, PaimonStagedObject.Plan plan,
            String uri, long bytes, String sha256) {
        return stage(owner, plan, c -> JdbcPaimonStagedObjects.reserve(c, plan, uri, bytes, sha256));
    }

    /** Durable single-submission fence, which must succeed before issuing PUT. */
    public void beginStage(ExecutionAnchor owner, PaimonStagedObject slot) {
        slot.requireOrdinary();
        stage(owner, slot.plan(), c -> {
            JdbcPaimonStagedObjects.start(c, slot);
            return null;
        });
    }

    /** Retain the originating provider acknowledgement, never a latest-key observation. */
    public void acknowledgeStage(ExecutionAnchor owner, PaimonStagedObject slot, ExactObjectRevision revision) {
        slot.requireOrdinary();
        JdbcObjectAcknowledgement.record(recorded -> receipt(owner, slot.plan(), c -> {
            JdbcPaimonStagedObjects.acknowledge(c, slot, revision);
            recorded.accept(revision);
            return null;
        }), () -> observedStage(owner, slot));
    }

    /** Recover only the exact acknowledgement already retained for this execution. */
    public ExactObjectRevision observedStage(ExecutionAnchor owner, PaimonStagedObject slot) {
        slot.requireOrdinary();
        return receipt(owner, slot.plan(), c -> JdbcPaimonStagedObjects.observed(c, slot));
    }

    /** A trusted format staging verifier has read and hashed this acknowledgement. */
    public CatalogObjectMembership.Receipt confirmStage(ExecutionAnchor owner, PaimonStagedObject slot,
            ExactObjectRevision revision, String verifiedDigest) {
        slot.requireOrdinary();
        return receipt(owner, slot.plan(), c -> JdbcPaimonStagedObjects.verify(c, slot, revision, verifiedDigest));
    }

    @FunctionalInterface private interface StageAction<T> {
        T run(Connection connection) throws SQLException;
    }

    private <T> T stage(ExecutionAnchor owner, PaimonStagedObject.Plan plan, StageAction<T> action) {
        return authorized(owner, (c, intent) -> {
            requireActiveStage(c, owner, plan, intent);
            return action.run(c);
        });
    }

    private void requireActiveStage(Connection c, ExecutionAnchor owner, PaimonStagedObject.Plan plan,
            WriteCommitEntry intent) throws SQLException {
        requireStageIntent(plan, intent);
        requireOriginalParent(c, owner, plan.root(), plan.parentRevision(), plan.parentSnapshot(), intent);
        if (JdbcPaimonCatalogRequests.frozen(c, intent).isPresent()) {
            throw new IllegalStateException("Paimon already has a sealed preparation");
        }
    }

    /** Physical observations can finish after logical seal or head advance, but never create another submit permit. */
    private <T> T receipt(ExecutionAnchor owner, PaimonStagedObject.Plan plan, StageAction<T> action) {
        return authorized(owner, (c, intent) -> {
            requireStageIntent(plan, intent);
            requireOriginalPlan(owner, plan.root(), plan.parentSnapshot(), intent);
            security.plan().verify(project(intent), guard.currentDeclaration(c), plan.root(), plan.parentRevision(),
                    plan.parentSnapshot());
            // Preserve the exact current table/deployment declaration; only its logical revision may have advanced.
            try (var lock = c.prepareStatement("SELECT * FROM paimon_catalog_heads "
                    + "WHERE table_uuid=? AND branch=? FOR SHARE")) {
                lock.setObject(1, plan.root().tableUuid());
                lock.setString(2, plan.root().branch());
                try (var row = lock.executeQuery()) {
                    if (!row.next() || !plan.root().equals(JdbcPaimonAcceptedRequests.root(row))) {
                        throw new IllegalStateException("Original Paimon receipt differs from its exact table scope");
                    }
                }
            }
            // The only allowed actions are exact locked slot ACK/observation/verification; no publication or cleanup.
            return action.run(c);
        });
    }

    private static void requireStageIntent(PaimonStagedObject.Plan plan, WriteCommitEntry intent) {
        if (!plan.fingerprint().equals(intent.commitFingerprint())) {
            throw new SecurityException("Paimon reservation belongs to another execution");
        }
    }

    private void requireOriginalPlan(ExecutionAnchor owner, Root root, long plannedSnapshot, WriteCommitEntry intent) {
        if (plannedSnapshot < 0 || plannedSnapshot == Long.MAX_VALUE || !deployment.equals(root.deployment())
                || !intent.tenantId().equals(root.tenant()) || !intent.catalogName().equals(deployment.catalog())
                || !intent.tableName().equals(root.schema() + "." + root.table())
                || intent.baseSnapshotId() != (plannedSnapshot == 0 ? -1 : plannedSnapshot)
                || !admittedOwner(owner, intent)) {
            throw new SecurityException("Paimon append parent is outside its original fenced intent");
        }
    }

    private void requireOriginalParent(Connection c, ExecutionAnchor owner, Root root, UUID plannedRevision,
            long plannedSnapshot, WriteCommitEntry intent) throws SQLException {
        requireOriginalPlan(owner, root, plannedSnapshot, intent);
        requireWritable(intent, true);
        security.plan().verify(project(intent), guard.currentDeclaration(c), root, plannedRevision, plannedSnapshot);
        try (var lock = c.prepareStatement("SELECT * FROM paimon_catalog_heads "
                + "WHERE table_uuid=? AND branch=? AND reference_revision=? AND snapshot_id=? FOR SHARE")) {
            lock.setObject(1, root.tableUuid());
            lock.setString(2, root.branch());
            lock.setObject(3, plannedRevision);
            lock.setLong(4, plannedSnapshot);
            try (var r = lock.executeQuery()) {
                if (!r.next() || !root.equals(JdbcPaimonAcceptedRequests.root(r))) {
                    throw new IllegalStateException("Original Paimon parent moved or belongs to another scope");
                }
            }
        }
    }

    /** Restore this authenticated execution's original sealed request for transmission after an uncertain reply. */
    public java.util.Optional<PaimonCatalogProposal> preparedForReplay(ExecutionAnchor owner) {
        return authorized(owner, (connection, intent) -> {
            if (intent.state() == WriteCommitState.ABORTED) throw new IllegalStateException("Aborted Paimon write");
            var found = JdbcPaimonCatalogRequests.frozen(connection, intent);
            if (found.isEmpty()) {
                if (intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
                    throw new IllegalStateException("Paimon replay lacks its sealed prepare");
                }
                return java.util.Optional.empty();
            }
            var p = found.orElseThrow().proposal();
            requireReplay(connection, owner, intent, p);
            return java.util.Optional.of(p);
        });
    }

    private void requireReplay(Connection connection, ExecutionAnchor owner, WriteCommitEntry intent,
            PaimonCatalogProposal proposal) throws SQLException {
        if (intent.state() == WriteCommitState.ABORTED) throw new IllegalStateException("Aborted Paimon write");
        requireIntent(owner, proposal, intent);
        lockHead(connection, proposal, intent);
        boolean published = JdbcPaimonCatalogPublications.accepted(connection, proposal);
        if (published != (intent.state() == WriteCommitState.COMMITTED)
                || !Objects.equals(intent.publication(), published ? committed(proposal) : null)) {
            throw new IllegalStateException("Catalog and journal disagree on Paimon replay");
        }
    }

    private <T> T authorized(ExecutionAnchor owner, Fenced<T> operation) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                fence(connection, owner);
                var intent = JdbcWriteCommitJournal.lockIntent(connection, owner.executionId());
                guard.requireWriteAuthority(connection, intent);
                guard.requireCatalog(connection, intent.tenantId());
                T outcome = operation.run(connection, intent);
                fence(connection, owner);
                connection.commit();
                return outcome;
            } catch (RuntimeException | SQLException failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Paimon catalog transaction outcome is unconfirmed", failure);
        }
    }

    private void fence(Connection c, ExecutionAnchor a) throws SQLException {
        security.fence().requireCurrent(c, a.executionId(), a.ownerId(), a.ownerIncarnation(), a.fencingToken());
    }

    private void requireIntent(ExecutionAnchor a, PaimonCatalogProposal p, WriteCommitEntry intent) {
        long base = p.parentSnapshot() == 0 ? -1 : p.parentSnapshot();
        if (!intent.commitFingerprint().equals(p.fingerprint()) || intent.baseSnapshotId() != base
                || !intent.catalogName().equals(deployment.catalog())
                || !admittedOwner(a, intent)) {
            throw new SecurityException("Paimon write has no matching current execution and journal authority");
        }
    }

    private static boolean admittedOwner(ExecutionAnchor a, WriteCommitEntry intent) {
        return intent.ownerId() != null && intent.executionFencingToken() > 0
                && (a.fencingToken() > intent.executionFencingToken()
                || (a.fencingToken() == intent.executionFencingToken() && sameOwner(a, intent)));
    }

    private static boolean sameOwner(ExecutionAnchor owner, WriteCommitEntry intent) {
        return owner.ownerId().equals(intent.ownerId()) && owner.ownerIncarnation().equals(intent.ownerIncarnation());
    }

    private boolean lockHead(Connection c, PaimonCatalogProposal p, WriteCommitEntry intent) throws SQLException {
        try (var lock = c.prepareStatement("SELECT * FROM paimon_catalog_heads WHERE table_uuid=? AND branch=? "
                + "AND catalog_name=? AND catalog_incarnation=? AND catalog_revision=? AND tenant_id=? FOR UPDATE")) {
            lock.setObject(1, p.tableUuid());
            lock.setString(2, p.branch());
            lock.setString(3, deployment.catalog());
            lock.setString(4, deployment.incarnation());
            lock.setLong(5, deployment.revision());
            lock.setString(6, intent.tenantId());
            try (var row = lock.executeQuery()) {
                if (!row.next() || !p.scope().tableRoot().equals(row.getString("table_root"))
                        || !p.scope().namespaceId().equals(row.getString("storage_namespace"))
                        || !intent.tableName().equals(
                                row.getString("schema_name") + "." + row.getString("table_name"))) {
                    throw new SecurityException("Paimon table is not owned by this exact deployment and tenant");
                }
                var target = JdbcPaimonAcceptedRequests.root(row);
                if (intent.state() == WriteCommitState.COMMITTED && target.schemaId() == 1) {
                    target = committedTarget(c, target, p).root();
                }
                var originalParent = acceptedOriginalParent(c, target, p.parentRevision(), p.parentSnapshot());
                security.sdk().verify(project(intent), p, guard.currentDeclaration(c), target.schemaId(),
                        target.schemaFingerprint(), originalParent);
                return p.parentRevision().equals(row.getObject("reference_revision", UUID.class))
                        && p.parentSnapshot() == row.getLong("snapshot_id");
            }
        }
    }

    /** A lost ACK may be replayed after a successful ALTER. The new schema is not its write target. */
    private static PaimonRetainedPublication committedTarget(Connection c, Root current, PaimonCatalogProposal p)
            throws SQLException {
        var accepted = JdbcPaimonAcceptedRequests.requireSnapshot(c, current, Math.addExact(p.parentSnapshot(), 1L));
        if (!accepted.fingerprint().equals(p.fingerprint())
                || !accepted.requestSha256().equals(p.requestDigest())
                || !accepted.membershipSha256().equals(p.membershipDigest())) {
            throw new IllegalStateException("Paimon replay differs from its accepted SDK publication");
        }
        return accepted;
    }

    private static Optional<PaimonAcceptedRequest> acceptedOriginalParent(Connection c, Root root, UUID revision,
            long snapshot) throws SQLException {
        if (snapshot == 0) return Optional.empty();
        var accepted = JdbcPaimonAcceptedRequests.appendParent(c, root, revision, snapshot);
        return Optional.of(JdbcPaimonAcceptedRequests.accepted(c, accepted));
    }


    private static boolean prepared(Connection c, PaimonCatalogProposal p) throws SQLException {
        try (var read = c.prepareStatement("SELECT table_uuid,branch,parent_revision,parent_snapshot,request_digest,"
                + "request_wire,membership_digest FROM paimon_catalog_preparations WHERE fingerprint=?")) {
            read.setString(1, p.fingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next()) return false;
                if (!p.tableUuid().equals(row.getObject(1, UUID.class)) || !p.branch().equals(row.getString(2))
                        || !p.parentRevision().equals(row.getObject(3, UUID.class))
                        || p.parentSnapshot() != row.getLong(4)
                        || !java.util.Arrays.equals(hex(p.requestDigest()), row.getBytes(5))
                        || !java.util.Arrays.equals(p.requestWire(), row.getBytes(6))
                        || !java.util.Arrays.equals(hex(p.membershipDigest()), row.getBytes(7))) {
                    throw new IllegalStateException("Paimon durable prepare differs from this replay");
                }
                return true;
            }
        }
    }

    private static void requireWritable(WriteCommitEntry intent, boolean current) {
        if (!current || intent.state() != WriteCommitState.PENDING || intent.publication() != null) {
            throw new IllegalStateException("Stale Paimon head or non-pending write");
        }
    }

    private static byte[] hex(String digest) { return HexFormat.of().parseHex(digest); }

    @FunctionalInterface private interface Fenced<T> {
        T run(Connection connection, WriteCommitEntry intent) throws SQLException;
    }

    @FunctionalInterface private interface Resolver {
        PaimonCatalogProposal resolve(Connection connection, WriteCommitEntry intent) throws SQLException;
    }

    @FunctionalInterface private interface Decision<T> {
        T decide(Connection connection, WriteCommitEntry intent, PaimonCatalogProposal proposal, boolean current)
                throws SQLException;
    }

    @FunctionalInterface private interface Action {
        void execute(Connection connection, WriteCommitEntry intent, boolean current) throws SQLException;
    }
}
