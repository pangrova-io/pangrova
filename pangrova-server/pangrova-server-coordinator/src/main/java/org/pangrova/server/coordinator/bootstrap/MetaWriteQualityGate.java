package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.task.ManagedWriteQualityGate;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.metastore.client.WriteQualityRules.Original;
import org.pangrova.metastore.client.WriteQualityRules.Permit;
import org.pangrova.metastore.client.WriteQualityRules.Roster;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/** Internal, synchronous bridge from the elected writer to the managed head CAS. */
record MetaWriteQualityGate(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        Optional<MetaSourceObjects> objects, Supplier<CoordinatorQualityQueryRunner.Manual> runner,
        Supplier<QueryManager> queries) implements ManagedWriteQualityGate {

    record Authorization(Permit permit, Optional<java.util.function.Function<String,
            org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedAppend>> generated,
            Optional<MetaPaimonInsert.Readback> paimon)
            implements Publication {
        Authorization(Permit permit) { this(permit, Optional.empty(), Optional.empty()); }

        Authorization {
            Objects.requireNonNull(permit);
            Objects.requireNonNull(generated);
            Objects.requireNonNull(paimon);
            if (generated.isPresent() && paimon.isPresent()) {
                throw new SecurityException("A generated append cannot be an original Paimon INSERT");
            }
        }

        @Override
        public void requireCommit(DistributedWriteCommitContext context) {
            var original = permit.original();
            if (context == null || !original.owner().anchor().executionId().equals(context.executionId())
                    || !original.scope().tenant().equals(context.tenantId())
                    || !original.scope().principal().equals(context.principal())
                    || !original.commitFingerprint().equals(context.commitFingerprint())) {
                throw new SecurityException("Write gate authorization belongs to a different commit");
            }
        }
    }

    @Override
    public boolean managed(CatalogDescriptor descriptor) {
        return MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                || MetaCatalogDeploymentProjection.managedPaimon(descriptor);
    }

    @Override
    public Authorization authorize(ExecutionAnchor anchor, SqlSessionAdmission session, WriteCommitEntry intent,
            SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
            Supplier<ExecutionAnchor> currentGrant) {
        var state = queries.get().getStateMachine(intent.queryId());
        var binding = requireParent(state, anchor, session, intent);
        if (!state.reserveJournalStatement()) throw new SecurityException("Writer lost its live work reservation");
        var access = access(session, intent, table);
        var catalog = access.catalog(intent.catalogName()).orElseThrow();
        projection.requireCurrent(intent.tenantId(), List.of(catalog));
        var runtime = access.runtime();
        UUID uuid;
        long revision;
        if (approval instanceof MetaPaimonInsert.Selected selected) {
            var parent = selected.requireCurrent().parent();
            if (selected.admission() != session || !parent.actor().equals(intent.principal())
                    || !parent.tenant().equals(intent.tenantId()) || !parent.catalog().equals(intent.catalogName())
                    || !parent.incarnation().equals(catalog.incarnationId())
                    || parent.catalogRevision() != catalog.revision()
                    || parent.authorizationRevision() != access.revision()
                    || !parent.schema().equals(table.schema()) || !parent.table().equals(table.table())
                    || !parent.uuid().toString().equals(selected.tableUuid())) {
                throw new SecurityException("Write gate differs from the elected Paimon schema");
            }
            selected.requireJournal(intent);
            uuid = parent.uuid();
            revision = parent.schemaRevision();
        } else {
            var response = runtime.managedIcebergCatalogAuthority().read(intent.tenantId(), intent.principal(),
                    intent.catalogName(), catalog.incarnationId(), catalog.revision(),
                    new ManagedIcebergCatalogAuthorityClient.LoadTable(table.schema(), table.table()),
                    access.deadline(), access.workflow());
            if (!(response instanceof ManagedIcebergCatalogAuthorityClient.Observation observed)
                    || !observed.value().present() || observed.value().tables().size() != 1) {
                throw new SecurityException("Cannot pin managed write quality table");
            }
            access.workflow().limit(observed.expiresAt());
            var head = observed.value().tables().get(0);
            uuid = UUID.fromString(head.tableUuid());
            revision = head.headRevision();
        }
        var scope = new Scope(intent.tenantId(), intent.principal(), access.revision(), intent.catalogName(),
                catalog.incarnationId(), table.schema(), table.table(), uuid);
        var original = new Original(binding.owner(), binding.acceptanceSha256(), scope, catalog.revision(),
                revision, intent.commitFingerprint());
        var issuer = CoordinatorMetaSqlSessionAdmission.attestWriteQuality(session, runtime,
                original, access.deadline(), access.workflow());
        var roster = read(original, access);
        Supplier<CoordinatorMetaCatalogAuthority.Access> current = () -> {
            if (queries.get().getStateMachine(intent.queryId()) != state
                    || !binding.equals(requireParent(state, anchor, session, intent))) {
                throw new SecurityException("Quality parent was replaced");
            }
            var fresh = access(session, intent, table);
            var actual = read(original, fresh);
            if (actual.revision() != roster.revision() || !actual.rules().equals(roster.rules())) {
                throw new SecurityException("Quality rules changed during write evaluation");
            }
            return fresh;
        };
        Optional<WriteQualityRules.Proof> proof = Optional.empty();
        if (!roster.rules().isEmpty()) {
            if (approval instanceof MetaPaimonInsert.Selected) {
                throw new SecurityException("Initial Paimon INSERT cannot cross an active quality rule");
            }
            var measured = new MetaWriteQualityResults(original, roster, objects.orElseThrow(), current);
            try {
                if (intent.fragments().size() != 1) throw new SecurityException("Missing elected INSERT receipt");
                proof = Optional.of(measured.evaluate(issuer, session, input, requireRunner(runner),
                        intent.fragments().get(0), rejected -> MetaRejectedInsert.bind(state, original,
                                intent, approval, currentGrant, rejected)));
            } catch (IOException failure) {
                throw new UncheckedIOException("Write measurement publication not confirmed", failure);
            }
        }
        var authorization = new Authorization(new Permit(original, roster.revision(), proof),
                MetaManagedInsert.generatedCommit(approval, intent),
                approval instanceof MetaPaimonInsert.Selected selected
                        ? Optional.of(new MetaPaimonInsert.Readback(selected, current)) : Optional.empty());
        authorization.requireCommit(intent.commitContext());
        return authorization;
    }

    static CoordinatorQualityQueryRunner.Manual requireRunner(Supplier<CoordinatorQualityQueryRunner.Manual> runner) {
        var active = runner.get();
        if (active == null) throw new IllegalStateException("Write quality rules require a live measurement runner");
        return active;
    }

    /** The admission is immutable. A renewal may only extend the lease of that exact grant. */
    static boolean currentGrant(ExecutionAnchor admitted, ExecutionAnchor current) {
        return current != null && MetaExecutionGrants.sameGrant(admitted, current)
                && !current.expiresAt().isBefore(admitted.expiresAt());
    }

    private static MetaQueryJournalPublisher.InitialQueryEvent requireParent(QueryStateMachine state,
            ExecutionAnchor anchor, SqlSessionAdmission session, WriteCommitEntry intent) {
        var parent = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session);
        if (state == null || state.isTerminal() || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || !currentGrant(parent.owner().anchor(), anchor)
                || !parent.owner().anchor().equals(state.journalGrant())
                || !state.isOwnedBy(intent.principal()) || !intent.queryId().equals(session.queryId())
                || !anchor.executionId().equals(session.queryId()) || !intent.tenantId().equals(state.getTenantId())
                || !intent.principal().equals(parent.subject().principal())
                || !intent.tenantId().equals(parent.subject().tenant())
                || !anchor.ownerId().equals(intent.ownerId())
                || !anchor.ownerIncarnation().equals(intent.ownerIncarnation())
                || anchor.fencingToken() != intent.executionFencingToken()) {
            throw new SecurityException("Writer differs from its authenticated parent");
        }
        var admitted = state.journalEvent(QueryState.QUEUED, () -> {
            throw new SecurityException("Missing original write acceptance");
        });
        if (!parent.acceptanceSha256().equals(state.journalAcceptanceSha256(admitted))) {
            throw new SecurityException("Writer differs from its accepted execution");
        }
        return parent;
    }

    private CoordinatorMetaCatalogAuthority.Access access(SqlSessionAdmission session,
            WriteCommitEntry intent, SchemaTableName table) {
        var writer = session.foregroundProof().orElseThrow().identity();
        if (!writer.principal().equals(intent.principal())) throw new SecurityException("Write principal changed");
        return catalogs.qualityAccess(writer, intent.tenantId(), intent.catalogName(), table.schema(), true);
    }

    private Roster read(Original original, CoordinatorMetaCatalogAuthority.Access access) {
        access.requireLive();
        var catalog = access.catalog(original.scope().catalog()).orElseThrow();
        projection.requireCurrent(original.scope().tenant(), List.of(catalog));
        if (catalog.revision() != original.catalogRevision()
                || access.revision() != original.scope().authorizationRevision()
                || !catalog.incarnationId().equals(original.scope().catalogIncarnation())) {
            throw new SecurityException("Write quality deployment or authority was replaced");
        }
        var roster = access.runtime().qualityRuleAuthority().writeRules(original, access.deadline(), access.workflow());
        access.requireLive();
        return roster;
    }
}
