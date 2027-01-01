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
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.LanceApproval;
import org.pangrova.metastore.client.WriteQualityRules.Roster;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.StatementAuthorityBinding;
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
        Supplier<QueryManager> queries) implements ManagedWriteQualityGate, ManagedWriteQualityGate.Stage,
        ManagedWriteQualityGate.Materialization, ManagedWriteQualityGate.RetainedFile {

    record LanceWrite(LanceApproval selected, CoordinatorMetaRuntime runtime) {}

    record Authorization(Permit permit, Optional<java.util.function.Function<String,
            org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedAppend>> generated,
            Optional<MetaPaimonInsert.Readback> paimon, Optional<LanceWrite> lance, Optional<MetaOrdinaryIcebergCommit> ordinary,
            Optional<MetaPrivateMaterializationNativeProducer> privateNative)
            implements Publication {
        Authorization(Permit permit, Optional<java.util.function.Function<String,
                org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedAppend>> generated,
                Optional<MetaPaimonInsert.Readback> paimon, Optional<LanceWrite> lance,
                Optional<MetaOrdinaryIcebergCommit> ordinary) {
            this(permit,generated,paimon,lance,ordinary,Optional.empty());
        }
        Authorization(Permit permit, Optional<java.util.function.Function<String,
                org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedAppend>> generated,
                Optional<MetaPaimonInsert.Readback> paimon, Optional<LanceWrite> lance) {
            this(permit, generated, paimon, lance, Optional.empty());
        }
        Authorization(Permit permit) { this(permit, Optional.empty(), Optional.empty(), Optional.empty()); }

        Authorization {
            Objects.requireNonNull(permit);
            Objects.requireNonNull(generated);
            Objects.requireNonNull(paimon);
            Objects.requireNonNull(lance);
            Objects.requireNonNull(ordinary);
            Objects.requireNonNull(privateNative);
            if (privateNative.isPresent() && (ordinary.isPresent() || generated.isPresent()
                    || paimon.isPresent() || lance.isPresent())) {
                throw new SecurityException("Private materialization cannot borrow another publication");
            }
            if (ordinary.isPresent() && (generated.isPresent() || paimon.isPresent() || lance.isPresent())) {
                throw new SecurityException("Ordinary first APPEND cannot borrow another publication");
            }
            if (generated.isPresent() && paimon.isPresent()
                    || lance.isPresent() && (paimon.isPresent() || generated.isPresent())) {
                throw new SecurityException("Conflicting managed write authorities");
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
                || MetaCatalogDeploymentProjection.managedPaimon(descriptor)
                // Route private Paimon to the enforcing gate, never to ungoverned generic commit.
                || "paimon".equals(descriptor.provider()) && descriptor.deploymentUse()
                        == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                || "lance".equals(descriptor.provider()) && MetaCatalogDeploymentProjection.supportsNameListing(descriptor);
    }

    Authorization authorizeCdc(MetaScheduledCdc.Grant grant, WriteCommitEntry intent, SchemaTableName table) {
        return authorizeCdc(grant, intent, table, Optional.empty());
    }

    Authorization authorizeCdc(MetaScheduledCdc.Grant grant, WriteCommitEntry intent, SchemaTableName table,
            Optional<MetaEventCdcTarget> events) {
        var initial = grant.initial();
        var anchor = grant.anchor();
        if (!anchor.equals(initial.owner().anchor()) || !anchor.executionId().equals(intent.queryId())
                || !intent.tenantId().equals(initial.subject().tenant())
                || !intent.principal().equals(initial.subject().principal())
                || !anchor.ownerId().equals(intent.ownerId())
                || !anchor.ownerIncarnation().equals(intent.ownerIncarnation())
                || anchor.fencingToken() != intent.executionFencingToken()
                || !table.toString().equals(intent.tableName()) || intent.copyFile() != null
                || intent.cdcSource() == null || intent.cdcSource().fence().isEmpty()) {
            throw new SecurityException("CDC writer differs from its accepted window");
        }
        var user = new org.pangrova.security.api.identity.UserIdentity(intent.principal(), java.util.Set.of(),
                java.util.Map.of("tenant_id", intent.tenantId()), java.time.Instant.now());
        var access = catalogs.insertAccess(user, intent.tenantId(), intent.catalogName(), table.schema());
        var catalog = access.catalog(intent.catalogName()).orElseThrow();
        long revision;
        if (events.isPresent()) {
            var event = events.orElseThrow();
            if (!catalog.matches(event.handle().getDescriptor()) || !grant.tableUuid().equals(event.stableId())
                    || access.revision() != grant.origin().authorizationRevision()
                    || intent.baseSnapshotId() != event.version()
                    || !event.plan().authorizationReceipt().equals(intent.authorizationReceipt())) {
                throw new SecurityException("Event head or authorization changed before commit");
            }
            revision = event.version();
        } else {
            var selected = access.runtime().managedIcebergCatalogAuthority().read(intent.tenantId(), intent.principal(),
                    intent.catalogName(), catalog.incarnationId(), catalog.revision(),
                    new ManagedIcebergCatalogAuthorityClient.LoadTable(table.schema(), table.table()),
                    access.deadline(), access.workflow());
            if (!(selected instanceof ManagedIcebergCatalogAuthorityClient.Observation observed)
                    || !observed.value().present() || observed.value().tables().size() != 1) {
                throw new SecurityException("Missing CDC table head");
            }
            access.workflow().limit(observed.expiresAt());
            var head = observed.value().tables().get(0);
            if (!grant.tableUuid().toString().equals(head.tableUuid())
                    || access.revision() != grant.origin().authorizationRevision()) {
                throw new SecurityException("CDC target or authorization changed");
            }
            revision = head.headRevision();
        }
        var scope = new Scope(intent.tenantId(), intent.principal(), access.revision(), intent.catalogName(),
                catalog.incarnationId(), table.schema(), table.table(), grant.tableUuid());
        var original = new Original(initial.owner(), initial.acceptanceSha256(), scope, catalog.revision(),
                revision, intent.commitFingerprint());
        var roster = read(original, access);
        if (!roster.rules().isEmpty()) throw new SecurityException("Unmeasured CDC quality rules");
        var result = new Authorization(new Permit(original, roster.revision(), Optional.empty()));
        result.requireCommit(intent.commitContext());
        return result;
    }

    @Override
    public Authorization authorizeStage(ExecutionAnchor anchor, WriteCommitEntry intent, SchemaTableName table,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.StageApproval approval) {
        var state = queries.get().getStateMachine(intent.queryId());
        if (!(approval instanceof MetaLanceInsert.Child child) || state == null || state.isTerminal()
                || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || !state.isOwnedBy(intent.principal()) || !intent.tenantId().equals(state.getTenantId())
                || !MetaExecutionGrants.sameOrRenewed(state.journalGrant(), anchor) || !intent.queryId().equals(anchor.executionId())
                || !child.permit().childExecutionId().equals(intent.queryId())
                || !child.receipt().equals(intent.authorizationReceipt())
                || !child.source().key().table().equals(table)
                || !child.permit().catalog().equals(intent.catalogName())
                || !state.reserveJournalStatement()) {
            throw new SecurityException("Stage publication differs from the original child admission");
        }
        var event = state.journalEvent(QueryState.QUEUED, () -> {
            throw new SecurityException("Missing Stage child acceptance");
        });
        var access = child.stageAccess(event);
        var catalog = access.catalog(intent.catalogName()).orElseThrow();
        var scope = new Scope(intent.tenantId(), intent.principal(), access.revision(), intent.catalogName(),
                catalog.incarnationId(), table.schema(), table.table(), MetaLanceInsert.stableId(child));
        var owner = MetaQueryOwner.from(access.runtime()).requireOwner(state.journalGrant(), intent.queryId(),
                access.deadline());
        var original = new Original(owner, state.journalAcceptanceSha256(event), scope, catalog.revision(),
                child.source().revision(), intent.commitFingerprint());
        var roster = read(original, access);
        if (!roster.rules().isEmpty()) throw new SecurityException("Stage write lacks measured quality evidence");
        var proof = new Permit(original, roster.revision(), Optional.empty());
        var result = new Authorization(proof, Optional.empty(), Optional.empty(),
                Optional.of(new LanceWrite(child, access.runtime())));
        result.requireCommit(intent.commitContext());
        return result;
    }

    @Override
    public Authorization authorize(ExecutionAnchor anchor, SqlSessionAdmission session, WriteCommitEntry intent,
            SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
            Supplier<ExecutionAnchor> currentGrant) {
        return authorizeStatement(anchor, session, intent, table, input, approval, currentGrant);
    }

    @Override
    public Authorization authorizeScheduledMaterialization(ExecutionAnchor anchor, StatementAuthorityBinding statement,
            WriteCommitEntry intent, SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
            Supplier<ExecutionAnchor> currentGrant) {
        if (!(statement instanceof MetaScheduledMaterializationRun run)
                || !(approval instanceof MetaManagedInsert.RefreshSelected)
                || approval.maintenanceStatementAuthority().orElse(null) != run) {
            throw new SecurityException("Scheduled quality gate lacks the exact refresh writer");
        }
        return authorizeStatement(anchor, statement, intent, table, input, approval, currentGrant);
    }

    @Override
    public Authorization authorizeFile(ExecutionAnchor anchor,
            org.pangrova.query.api.session.QuerySession.RetainedFileAuthority statement,
            WriteCommitEntry intent, SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval approval,
            Supplier<ExecutionAnchor> currentGrant) {
        if (!(statement instanceof MetaRetainedFileAdmission file)
                || approval.retainedFileAuthority().orElse(null) != file) {
            throw new SecurityException("Unbound retained FILE request");
        }
        file.requireCurrent();
        return authorizeStatement(anchor, file, intent, table, input, approval, currentGrant);
    }

    private Authorization authorizeStatement(ExecutionAnchor anchor, StatementAuthorityBinding session,
            WriteCommitEntry intent, SchemaTableName table, Supplier<List<TypedRow>> input,
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval approval,
            Supplier<ExecutionAnchor> currentGrant) {
        var state = queries.get().getStateMachine(intent.queryId());
        var binding = requireParent(state, anchor, session, intent);
        if (!state.reserveJournalStatement()) throw new SecurityException("Writer lost its live work reservation");
        var privateWriter = approval instanceof MetaPaimonInsert.Selected elected && elected.privateFirstWriter()
                ? elected : null;
        var access = privateWriter == null ? access(session, intent, table) : privateWriter.privateAccess();
        var catalog = privateWriter == null ? access.catalog(intent.catalogName()).orElseThrow() : null;
        String incarnation;
        long catalogRevision;
        if (privateWriter == null) {
            projection.requireCurrent(intent.tenantId(), List.of(catalog));
            incarnation = catalog.incarnationId();
            catalogRevision = catalog.revision();
        } else {
            var descriptor = privateWriter.requirePrivateDeployment(access);
            incarnation = descriptor.incarnationId();
            catalogRevision = descriptor.revision();
        }
        var runtime = access.runtime();
        UUID uuid;
        long revision;
        if (approval instanceof LanceApproval selected) {
            var parent = selected.source();
            if (selected.requireCurrent() != selected || !selected.receipt().equals(intent.authorizationReceipt())
                    || !parent.key().tenant().equals(intent.tenantId()) || !parent.key().table().equals(table)
                    || !parent.tableId().equals(selected.tableUuid()) || parent.version() != selected.snapshotId()
                    || !catalog.matches(selected.catalog().getDescriptor())) {
                throw new SecurityException("Lance writer differs from the elected declaration");
            }
            if (selected instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval blob) {
                MetaLanceInsert.accepted(blob).electOriginalBeforeQuality(runtime,intent);
            }
            uuid = MetaLanceInsert.stableId(selected);
            revision = parent.revision();
        } else if (approval instanceof MetaPaimonInsert.Selected selected) {
            var parent = selected.requireCurrent().parent();
            if (selected.admission() != session || !parent.actor().equals(intent.principal())
                    || !parent.tenant().equals(intent.tenantId()) || !parent.catalog().equals(intent.catalogName())
                    || !parent.incarnation().equals(incarnation)
                    || parent.catalogRevision() != catalogRevision
                    || parent.authorizationRevision() != access.revision()
                    || !parent.schema().equals(table.schema()) || !parent.table().equals(table.table())
                    || !parent.uuid().toString().equals(selected.tableUuid())) {
                throw new SecurityException("Write gate differs from the elected Paimon schema");
            }
            selected.requireJournal(intent);
            uuid = parent.uuid();
            revision = parent.headRevision();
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
                incarnation, table.schema(), table.table(), uuid);
        var original = new Original(binding.owner(), binding.acceptanceSha256(), scope, catalogRevision,
                revision, intent.commitFingerprint());
        var issuer = session instanceof MetaScheduledMaterializationRun run
                ? run.attestWriteQuality(runtime, original, access.deadline(), access.workflow())
                : session instanceof MetaRetainedFileAdmission file
                ? file.attestWriteQuality(runtime, original, access.deadline(), access.workflow())
                : CoordinatorMetaSqlSessionAdmission.attestWriteQuality((SqlSessionAdmission) session, runtime,
                        original, access.deadline(), access.workflow());
        var roster = read(original, access, privateWriter);
        Supplier<CoordinatorMetaCatalogAuthority.Access> current = () -> {
            if (queries.get().getStateMachine(intent.queryId()) != state
                    || !binding.equals(requireParent(state, anchor, session, intent))) {
                throw new SecurityException("Quality parent was replaced");
            }
            var fresh = privateWriter == null ? access(session, intent, table) : privateWriter.privateAccess();
            var actual = read(original, fresh, privateWriter);
            if (actual.revision() != roster.revision() || !actual.rules().equals(roster.rules())) {
                throw new SecurityException("Quality rules changed during write evaluation");
            }
            return fresh;
        };
        Optional<WriteQualityRules.Proof> proof = Optional.empty();
        if (!roster.rules().isEmpty()) {
            if (session instanceof MetaScheduledMaterializationRun) {
                throw new SecurityException("Scheduled refresh cannot bypass an active original quality rule");
            }
            if (privateWriter != null) {
                throw new SecurityException("Private first writer cannot borrow a published quality rule");
            }
            var measured = new MetaWriteQualityResults(original, roster, objects.orElseThrow(), current);
            try {
                byte[] rejectedOriginal;
                if (approval instanceof MetaPaimonInsert.Selected selected) {
                    selected.requireJournal(intent);
                    rejectedOriginal = MetaWriteQualityResults.electedRoster(intent.fragments());
                } else if (approval instanceof LanceApproval) {
                    rejectedOriginal = MetaWriteQualityResults.electedRoster(intent.fragments());
                } else {
                    if (intent.fragments().size() != 1) throw new SecurityException("Missing elected INSERT receipt");
                    rejectedOriginal=intent.fragments().get(0);
                }
                boolean needsAppendMeasurement = approval instanceof MetaPaimonInsert.Selected
                        && intent.fragments().stream().anyMatch(fragment -> !org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.isEnvelope(fragment));
                if (approval instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval blob) {
                    needsAppendMeasurement = MetaLanceInsert.accepted(blob).electedInputRows(intent) > 0;
                } else if (approval instanceof LanceApproval selected) {
                    // The verified ordinary roster supplies the actual number of new rows.
                    // A zero-output attempt does not need a synthetic input measurement.
                    needsAppendMeasurement=MetaLanceWinners.require(runtime,selected,intent).publication().winners().stream()
                            .anyMatch(w->w.rows()>0);
                }
                proof = Optional.of(measured.evaluate(issuer, session, input, requireRunner(runner),
                        rejectedOriginal, needsAppendMeasurement,
                        rejected -> {
                            if (approval instanceof MetaPaimonInsert.Selected selected) {
                                selected.bindRejectedCleanup(state,original,intent,currentGrant,current);
                            } else if (approval instanceof LanceApproval selected) {
                                MetaLanceInsert.bindRejectedWrite(runtime,selected,state,original,intent,currentGrant,current);
                            } else {
                                MetaRejectedInsert.bind(state, original,intent,approval,currentGrant,rejected);
                            }
                        }));
            } catch (IOException failure) {
                throw new UncheckedIOException("Write measurement publication not confirmed", failure);
            }
        }
        var authorization = new Authorization(new Permit(original, roster.revision(), proof),
                MetaManagedInsert.generatedCommit(approval, intent),
                approval instanceof MetaPaimonInsert.Selected selected
                        ? Optional.of(new MetaPaimonInsert.Readback(selected, current)) : Optional.empty(),
                approval instanceof LanceApproval lance ? Optional.of(new LanceWrite(lance, runtime)) : Optional.empty(),
                MetaManagedInsert.ordinaryCommit(approval,current),
                MetaManagedInsert.privateNativeCommit(approval,current));
        authorization.requireCommit(intent.commitContext());
        return authorization;
    }

    static CoordinatorQualityQueryRunner.Manual requireRunner(Supplier<CoordinatorQualityQueryRunner.Manual> runner) {
        var active = runner.get();
        if (active == null) throw new IllegalStateException("Write quality rules require a live measurement runner");
        return active;
    }

    private static MetaQueryJournalPublisher.InitialQueryEvent requireParent(QueryStateMachine state,
            ExecutionAnchor anchor, StatementAuthorityBinding session, WriteCommitEntry intent) {
        var parent = session instanceof MetaScheduledMaterializationRun run
                ? run.binding() : session instanceof MetaRetainedFileAdmission file
                ? file.binding() : CoordinatorMetaSqlSessionAdmission.initialQueryEvent((SqlSessionAdmission) session);
        if (session instanceof MetaRetainedFileAdmission file) file.requireCurrent();
        if (session instanceof MetaScheduledMaterializationRun run
                && (state == null || state.scheduledMaterializationRefresh().orElse(null) != run)) {
            throw new SecurityException("Scheduled write parent changed");
        }
        if (state == null || state.isTerminal() || !state.hasJournalOwnership() || !state.hasJournalPublisher()
                || !MetaExecutionGrants.sameOrRenewed(parent.owner().anchor(), anchor)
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

    private CoordinatorMetaCatalogAuthority.Access access(StatementAuthorityBinding session,
            WriteCommitEntry intent, SchemaTableName table) {
        var writer = session instanceof MetaScheduledMaterializationRun run ? run.user()
                : session instanceof MetaRetainedFileAdmission file ? file.user()
                : ((SqlSessionAdmission) session).foregroundProof().orElseThrow().identity();
        if (!writer.principal().equals(intent.principal())) throw new SecurityException("Write principal changed");
        return catalogs.qualityAccess(writer, intent.tenantId(), intent.catalogName(), table.schema(), true);
    }

    private Roster read(Original original, CoordinatorMetaCatalogAuthority.Access access) {
        return read(original, access, null);
    }

    private Roster read(Original original, CoordinatorMetaCatalogAuthority.Access access,
            MetaPaimonInsert.Selected privateWriter) {
        access.requireLive();
        long revision;
        String incarnation;
        if (privateWriter == null) {
            var catalog = access.catalog(original.scope().catalog()).orElseThrow();
            projection.requireCurrent(original.scope().tenant(), List.of(catalog));
            revision = catalog.revision();
            incarnation = catalog.incarnationId();
        } else {
            var descriptor = privateWriter.requirePrivateDeployment(access);
            var parent = privateWriter.parent();
            if (!original.owner().anchor().executionId().equals(privateWriter.admission().queryId())
                    || !original.scope().catalog().equals(parent.catalog())
                    || !original.scope().principal().equals(parent.actor())
                    || !original.scope().tenant().equals(parent.tenant())
                    || !original.scope().schema().equals(parent.schema())
                    || !original.scope().table().equals(parent.table())
                    || !original.scope().tableUuid().equals(parent.uuid())) {
                throw new SecurityException("Private quality selection differs from its original Paimon slot");
            }
            revision = descriptor.revision();
            incarnation = descriptor.incarnationId();
        }
        if (revision != original.catalogRevision() || access.revision() != original.scope().authorizationRevision()
                || !incarnation.equals(original.scope().catalogIncarnation())) {
            throw new SecurityException("Write quality deployment or authority was replaced");
        }
        var roster = access.runtime().qualityRuleAuthority().writeRules(original, access.deadline(), access.workflow());
        access.requireLive();
        return roster;
    }
}
