package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.OriginalSdk;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonInsertContext;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Initial;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;

import java.util.List;
import java.util.Optional;

/** One statement's immutable parent. Publication still requires an independently issued SDK write. */
final class MetaPaimonInsert implements MetaManagedInsert.StatementLease {
    private final Target target;
    private final PaimonInsertContext context;
    private final PluginConnectorHandleFactory factory;
    private final ConnectorCatalogHandle handle;
    private final ConnectorMetadata metadata;
    private final Schema parent;
    private final Optional<MetaPaimonParent> accepted;
    private final MetaPaimonWinners winners = new MetaPaimonWinners();
    private boolean handleReleased;
    private boolean closed;

    private MetaPaimonInsert(Target target, PaimonInsertContext context, PluginConnectorHandleFactory factory,
            ConnectorCatalogHandle handle, ConnectorMetadata metadata, Schema parent, Optional<MetaPaimonParent> accepted) {
        this.accepted = accepted;
        this.parent = parent;
        this.target = target;
        this.context = context;
        this.factory = factory;
        this.handle = handle;
        this.metadata = metadata;
    }

    static MetaPaimonInsert open(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, Access access) {
        return open(authority, admission, session, name, descriptor, access, null);
    }

    static MetaPaimonInsert open(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, Access access, MetaPaimonPrivateCreation.Original privateWriter) {
        return openTarget(authority, admission, session, name, descriptor, access, privateWriter, null);
    }

    static MetaPaimonInsert openMutation(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, Access access, MetaPaimonMutationLease source) {
        return openTarget(authority, admission, session, name, descriptor, access, null, java.util.Objects.requireNonNull(source));
    }

    private static MetaPaimonInsert openTarget(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, Access access, MetaPaimonPrivateCreation.Original privateWriter,
            MetaPaimonMutationLease mutation) {
        var target = new Target(authority, admission, session, name, descriptor, privateWriter, mutation);
        var selected = target.select(access);
        var row = target.read(selected);
        var properties = new MetaPaimonTables(authority.catalogs(), authority.projection(),
                authority.secrets(), authority.pluginDirectory()).resolved(selected);
        var factory = new PluginConnectorHandleFactory(MetaPaimonInsert.class.getClassLoader(), authority.secrets(),
                ignored -> Optional.empty(), ignored -> Optional.empty(), authority.pluginDirectory());
        ConnectorCatalogHandle handle = null;
        try {
            var schema = target.restore(factory, row, properties);
            var declaration = new SourceCatalogDeclaration(schema.root().deployment(), descriptor.provider(),
                    descriptor.properties(), descriptor.allowedTenants(), descriptor.storageContract());
            var initial = new Initial(schema.root(), row.reference(), schema.seed(), declaration);
            var accepted = row.published().map(head -> {
                target.requireRole(row.tenant());
                var deadline = selected.limit(CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission));
                var original = mutation != null ? access.runtime().paimonCatalog().foregroundOriginal(mutation.pin(),row,deadline,access.workflow())
                        : privateWriter == null ? access.runtime().paimonCatalog().retained(row, deadline, access.workflow())
                        : access.runtime().paimonCatalog().privateIssuerOriginal(row, admission.queryId(), deadline, access.workflow());
                return new MetaPaimonParent(original.bind(head.bind(schema.root())), original.members());
            });
            var context = new PaimonInsertContext(initial, accepted.map(MetaPaimonParent::publication),
                    session, () -> target.verify(row));
            handle = factory.openPaimonInsert(descriptor, context);
            return new MetaPaimonInsert(target, context, factory, handle, handle.getMetadata(session), row, accepted);
        } catch (RuntimeException | Error failure) {
            try {
                if (handle != null) handle.shutdown();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            try {
                factory.shutdown();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    static Selected accepted(NativeWriteCommitTracker writes, String query,
            NativeWriteCommitTracker.WriteCommitState pending) {
        if (pending == null || !(writes.managedApproval(query, pending) instanceof Selected selected)
                || selected.admission() != writes.requireAdmission(query, pending)
                || !pending.authorizationReceipt().equals(selected.receipt())
                || !selected.acceptedMode().equals(pending.allocationIntent().sqlWriteMode())
                || pending.copyFile() != null || pending.cdcSource() != null) {
            throw new SecurityException("Missing original Paimon INSERT");
        }
        return selected;
    }

    static PaimonOriginalReadExchange readExchange(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes) {
        return new PaimonOriginalReadExchange(tasks::getTaskRequest, tasks::getWorkerForTask, request -> {
            var id = request.getAttempt().getQueryOrJobId();
            var pending = writes.peekWriteState(id);
            var selected = accepted(writes, id, pending);
            if (!java.util.Arrays.equals(pending.writeOutputBinding(),
                    request.getExecutionOptions().getWrite().getOutputBinding().toByteArray())) {
                throw new SecurityException("Paimon Worker output changed after allocation");
            }
            return selected.allocation(request);
        }, new MetaPaimonTaskRead(writes));
    }

    private record Target(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, MetaPaimonPrivateCreation.Original privateWriter,
            MetaPaimonMutationLease mutation) {
        Access current() {
            if (mutation != null) {
                var access = authority.catalogs().managedTableAccess(admission.foregroundProof().orElseThrow().identity(),
                        admission.tenantId(),name.catalog(),name.schema(),true);
                access.requirePaimonMutation(mutation.policy());
                return access;
            }
            if (privateWriter == null) return authority.authorize(admission, name);
            privateWriter.requireWriter(admission, name);
            return authority.catalogs().read(admission.foregroundProof().orElseThrow().identity());
        }

        MetaPaimonTables.Selection select(Access access) {
            var scope = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
            var projection = authority.projection();
            com.google.protobuf.ByteString namespace;
            if (privateWriter == null) {
                var catalog = access.catalog(name.catalog()).filter(c -> c.matches(descriptor)).orElseThrow();
                projection.requireCurrent(access.tenant(), List.of(catalog));
                namespace = projection.requirePaimonNamespace(descriptor);
            } else {
                privateWriter.requireWriter(admission, name);
                if (!access.principal().equals(session.getUser())) throw new SecurityException("Private writer actor changed");
                requireRole(access.tenant());
                namespace = projection.requirePrivatePaimonNamespace(access.tenant(), descriptor);
            }
            if (scope.isClosed() || !scope.queryId().equals(admission.queryId())
                    || !admission.foregroundProof().orElseThrow().identity().principal().equals(session.getUser())
                    || !access.tenant().equals(session.getProperties().get("tenant_id"))) {
                throw new SecurityException("Paimon INSERT lost its original SQL admission");
            }
            return new MetaPaimonTables.Selection(access, session.getUser(), name, descriptor, projection,
                    namespace);
        }

        void requireRole(String tenant) {
            authority.paimonRole()
                    .orElseThrow(() -> new SecurityException("Paimon INSERT requires a qualified deployment"))
                    .requireQualified(descriptor, tenant);
        }

        Schema read(MetaPaimonTables.Selection selection) {
            if (mutation != null) return mutation.current(selection.access());
            var grant = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            return privateWriter == null ? selection.read(SchemaPurpose.APPEND, selection.limit(grant))
                    : selection.readPrivateIssuer(admission.queryId(), selection.limit(grant));
        }

        void verify(Schema original) {
            requireParent(original, read(select(current())));
        }

        private static void requireParent(Schema original, Schema row) {
            if (!java.util.Arrays.equals(original.schemaJson(), row.schemaJson())
                    || row.authorizationRevision() != original.authorizationRevision()
                    || row.schemaRevision() != original.schemaRevision()
                    || !row.reference().equals(original.reference())
                    || !row.published().equals(original.published())
                    || !row.uuid().equals(original.uuid()) || !row.root().equals(original.root())
                    || !row.storageNamespaceSha256().equals(original.storageNamespaceSha256())
                    || !row.nativeNamespace().equals(original.nativeNamespace())
                    || !row.declarationSha256().equals(original.declarationSha256())
                    || row.schemaId() != original.schemaId() || !row.fingerprint().equals(original.fingerprint())
                    || !row.schemaSha256().equals(original.schemaSha256())) {
                throw new SecurityException("Paimon INSERT parent changed");
            }
        }

        PaimonSchema restore(PluginConnectorHandleFactory factory, Schema row,
                java.util.Map<String, String> properties) {
            try (var service = factory.acquireService(descriptor.provider(), PaimonCatalogFormat.class).orElseThrow()) {
                return service.call(format -> PaimonSchema.restore(format, properties, row));
            }
        }
    }

    @Override public void verify(SqlSessionAdmission session, QualifiedTableName table) {
        if (closed || handleReleased || session != target.admission() || !target.name().equals(table)) {
            throw new SecurityException("Paimon INSERT lease changed");
        }
        context.requireCurrent().run();
    }

    ConnectorTableMetadata declaration(ConnectorSession session, QualifiedTableName table, CatalogSnapshot catalog,
            Access access) {
        context.requireSession(session);
        if (!target.name().equals(table) || !catalog.matches(target.descriptor())
                || parent.authorizationRevision() != access.revision()
                || !access.tenant().equals(context.original().root().tenant())) {
            throw new SecurityException("Paimon INSERT planning authority changed");
        }
        return metadata.describeNamedTable(target.session(), new SchemaTableName(table.schema(), table.table()))
                .orElseThrow();
    }

    private String acceptedDeletePlanSha256;

    synchronized void confirmDeletePlan(com.google.protobuf.ByteString plan,boolean bind) {
        var mutation=mutation().orElseThrow();
        if (!java.util.Set.of("DELETE","MERGE").contains(mutation.policy().actions().statementMode()) || plan.isEmpty() || plan.size()>65536) {
            throw new SecurityException("Missing bounded original matched DELETE plan");
        }
        var sha=org.pangrova.common.crypto.Sha256Digests.sha256Hex(plan.toByteArray());
        if (bind && acceptedDeletePlanSha256==null) acceptedDeletePlanSha256=sha;
        if (!sha.equals(acceptedDeletePlanSha256)) throw new SecurityException("Immutable SQL DELETE plan changed");
    }

    Optional<MetaPaimonMutationLease> mutation() { return Optional.ofNullable(target.mutation()); }

    boolean privateFirstWriter() { return target.privateWriter() != null; }

    /** Only the already-open INSERT owner may inspect its original write declaration; not a read handle. */
    ConnectorTableMetadata privateDeclaration(ConnectorSession session, QualifiedTableName table) {
        if (!privateFirstWriter() || !target.name().equals(table)) throw new SecurityException("Not the enrolled INSERT target");
        context.requireSession(session);
        verify(target.admission(), table);
        return metadata.describeNamedTable(target.session(), new SchemaTableName(table.schema(), table.table())).orElseThrow();
    }

    @Override public ConnectorMetadata metadata() { return metadata; }

    @Override public Approval select(WriteAuthorizationReceipt receipt) {
        target.requireRole(parent.tenant());
        return new Selected(this, receipt);
    }

    @Override public synchronized void release() {
        if (closed) return;
        if (!handleReleased) {
            handle.shutdown();
            handleReleased = true;
        }
        factory.shutdown();
        closed = true;
    }

    /** Reopen only the elected versions after the original redo has been durably acknowledged. */
    record Readback(Selected selected, java.util.function.Supplier<Access> current) {
        CommittedWrite commit(WriteCommitEntry entry, MetaWriteJournal.Selected journal) {
            selected.requireCurrent().requireJournal(entry);
            var lease = selected.lease();
            var target = lease.target;
            var authority = target.authority();
            var deployment = authority.paimonRole().orElseThrow();
            var access = current.get();
            var table = target.select(access);
            var deadline = table.limit(CoordinatorMetaSqlSessionAdmission.initialQueryEvent(selected.admission()));
            var resolved = new MetaPaimonTables(authority.catalogs(), authority.projection(), authority.secrets(),
                    authority.pluginDirectory()).resolved(table);
            var original = lease.context.original();
            var plan = new PaimonStagedObject.Plan(original.root(), lease.parent.currentReference(),
                    lease.parent.parentSnapshot(), entry.commitFingerprint());
            var client = access.runtime().paimonCatalog().publication(lease.parent, journal.permit(),
                    deadline, access.workflow());
            if (selected.paimonMutationActions().isPresent()) {
                var actions=selected.paimonMutationActions().orElseThrow();
                if (entry.fragments().size()!=1 || !actions.statementMode().equals(entry.writeMode())) throw new SecurityException("Unqualified original Paimon mutation");
                client=client.forOriginalMutation(actions,entry.fragments().get(0));
            }
            var publication = new MetaPaimonPublication(plan, lease.accepted, entry.fragments(), client,
                    table::requireCurrent,
                    command -> journal.candidate(command, deadline, access.workflow()), journal::confirm);
            try (var service = lease.factory.acquireService(target.descriptor().provider(), PaimonCatalogFormat.class)
                    .orElseThrow()) {
                return service.call(format -> publication.commit(format, original.seed(), resolved, deployment.drafts()));
            }
        }

        void verify(WriteCommitEntry entry) {
            var issued = selected.requireCurrent().requireJournal(entry);
            var lease = selected.lease();
            var target = lease.target;
            var authority = target.authority();
            var access = current.get();
            var resolved = new MetaPaimonTables(authority.catalogs(), authority.projection(), authority.secrets(),
                    authority.pluginDirectory()).resolved(target.select(access));
            var provider = target.descriptor().provider();
            var checkpoint = ConnectorServiceLease.hostCallback(access.workflow()::requireLive);
            try (var service = lease.factory.acquireService(provider, PaimonCatalogFormat.class).orElseThrow()) {
                service.call(format -> {
                    try {
                        var fragments = entry.fragments();
                        for (int i = 0; i < issued.size(); i++) {
                            checkpoint.run();
                            format.verifyIssuedAppend(issued.get(i), fragments.get(i), resolved, checkpoint);
                        }
                    } catch (java.io.IOException failure) {
                        throw new java.io.UncheckedIOException("Paimon elected original readback failed", failure);
                    }
                    return null;
                });
            }
            current.get();
        }
    }

    record Selected(MetaPaimonInsert lease, WriteAuthorizationReceipt receipt) implements OriginalSdk {
        @Override public ConnectorCatalogHandle catalog() { return lease.handle; }
        @Override public ConnectorMetadata metadata() { return lease.metadata; }
        SqlSessionAdmission admission() { return lease.target.admission(); }
        Schema parent() { return lease.parent; }
        boolean privateFirstWriter() { return lease.privateFirstWriter(); }
        @Override public void bindPaimonDeletePlan(com.google.protobuf.ByteString authorizedPlan) {
            requireCurrent();
            lease.confirmDeletePlan(authorizedPlan,true);
        }

        @Override public Optional<org.pangrova.protocol.catalog.PaimonMutationActions> paimonMutationActions() {
            return lease.mutation().map(source -> source.policy().actions());
        }

        String acceptedMode() {
            return paimonMutationActions().map(org.pangrova.protocol.catalog.PaimonMutationActions::statementMode)
                    .orElse("INSERT");
        }

        Access privateAccess() {
            if (!privateFirstWriter()) throw new SecurityException("Missing exact private Paimon writer");
            return lease.target.current();
        }

        CatalogDescriptor requirePrivateDeployment(Access access) {
            if (!privateFirstWriter()) throw new SecurityException("Missing exact private Paimon writer");
            var selection = lease.target.select(access);
            var exact = lease.target.read(selection);
            Target.requireParent(parent(), exact);
            return selection.descriptor();
        }

        @Override public long snapshotId() { return parent().parentSnapshot() == 0 ? -1 : parent().parentSnapshot(); }
        @Override public String tableUuid() { return lease.context.original().root().tableUuid().toString(); }

        @Override public Selected requireCurrent() {
            lease.target.requireRole(parent().tenant());
            lease.verify(lease.target.admission(), lease.target.name());
            return this;
        }

        @Override public OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, byte[] output) {
            var initial = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission()).owner().anchor();
            CoordinatorReadTaskApproval.approvalExpiry(initial, owner, owner.expiresAt());
            if (!parent().tenant().equals(tenant)) throw new SecurityException("Paimon INSERT tenant changed");
            var seed = lease.context.original().seed();
            try (var sdk = lease.factory.acquireService(catalog().getDescriptor().provider(), PaimonCatalogFormat.class)
                    .orElseThrow()) {
                // The native declaration, not a coordinator heuristic, selects exclusive PK/sequence writers.
                boolean exclusive = sdk.call(format -> format.requiresSingleIssuedWriter(seed));
                if (paimonMutationActions().isPresent() && (!exclusive || snapshotId() <= 0)) {
                    throw new SecurityException("A fixed-PK mutation requires one exclusive positive parent");
                }
                return new OriginalSdkWritePlan(owner, tenant, com.google.protobuf.ByteString.copyFrom(output),
                        task -> lease.winners.issue(task, requireCurrent().allocation(task)), exclusive, 0,
                        org.pangrova.protocol.catalog.PaimonAppendWinner.MAX_ELECTED, exclusive ? null : (plan, workers) -> {
                            requireCurrent();
                            try {
                                var handle=org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(output).getConnector().getOutputHandle();
                                var pieces=org.pangrova.protocol.substrait.PaimonLiteralSlices.split(plan,handle.getWriteColumnNamesList(),workers);
                                lease.winners.bindOriginal(plan,pieces);
                                return pieces;
                            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                                throw new IllegalArgumentException("Invalid original Paimon append output", malformed);
                            }
                        });
            }
        }

        /** Reopen the exact bound output persisted by the tracker before reserving any external effects. */
        List<OriginalSdkWriteIssuance> requireJournal(WriteCommitEntry entry) {
            if (!entry.queryId().equals(admission().queryId()) || !receipt.equals(entry.authorizationReceipt())
                    || entry.fragments().isEmpty() || entry.cdcSource() != null || entry.copyFile() != null
                    || !acceptedMode().equals(entry.writeMode()) || entry.baseSnapshotId() != snapshotId()) {
                throw new SecurityException("Paimon journal differs from its original INSERT");
            }
            var initial = lease.context.original();
            var intent = new PaimonCatalogFormat.JournalIntent(entry.tableName(), entry.writeMode(),
                    entry.baseSnapshotId(), entry.writeOutputBinding(), entry.commitFingerprint(), true);
            var plan = new PaimonStagedObject.Plan(initial.root(), parent().currentReference(),
                    parent().parentSnapshot(), entry.commitFingerprint());
            var issued = lease.winners.requireJournal(entry, plan, initial.seed().sha256(), paimonMutationActions());
            var provider = initial.declaration().provider();
            try (var service = lease.factory.acquireService(provider, PaimonCatalogFormat.class).orElseThrow()) {
                service.call(format -> {
                    format.verifyPlannedAppend(intent, initial.declaration(), initial.root(),
                            parent().currentReference(), parent().parentSnapshot());
                    format.requireSeedOutput(intent, initial.seed());
                    return null;
                });
            }
            return issued;
        }

        void bindRejectedCleanup(org.pangrova.query.lifecycle.QueryStateMachine state,
                org.pangrova.metastore.client.WriteQualityRules.Original original, WriteCommitEntry entry,
                java.util.function.Supplier<ExecutionAnchor> grant, java.util.function.Supplier<Access> current) {
            var owner=original.owner().anchor();
            var issued=requireCurrent().requireJournal(entry);
            if(!owner.equals(state.journalGrant()) || !owner.executionId().equals(entry.queryId())
                    || !entry.commitFingerprint().equals(original.commitFingerprint())
                    || !receipt.equals(entry.authorizationReceipt()) || !tableUuid().equals(original.scope().tableUuid().toString())) {
                throw new SecurityException("Rejected Paimon receipt differs from original writer");
            }
            var access=current.get();
            var resolved=new MetaPaimonTables(lease.target.authority().catalogs(),lease.target.authority().projection(),
                    lease.target.authority().secrets(),lease.target.authority().pluginDirectory()).resolved(lease.target.select(access));
            var fragments=entry.fragments().stream().map(byte[]::clone).toList();
            new Readback(this,current).verify(entry); // physical original before installing a terminal cleanup
            Runnable checkpoint=()->{
                access.requireLive();
                var active=grant.get();
                if(!MetaExecutionGrants.sameOrRenewed(owner,active) || !active.expiresAt().isAfter(java.time.Instant.now()))
                    throw new SecurityException("Rejected Paimon writer lost its original live retirement owner");
            };
            state.bindRejectedWriteCleanup(owner,()->{
                checkpoint.run();
                try(var service=lease.factory.acquireService(catalog().getDescriptor().provider(),PaimonCatalogFormat.class).orElseThrow()) {
                    var host=ConnectorServiceLease.hostCallback(checkpoint);
                    service.call(format->{
                        try {
                            for(int j=0;j<issued.size();j++) {
                                host.run();
                                format.reclaimRejectedIssuedAppend(issued.get(j),fragments.get(j),resolved,host);
                            }
                        } catch(java.io.IOException e) {throw new java.io.UncheckedIOException("Original rejected Paimon version retirement unconfirmed",e);}
                        return null;
                    });
                }
            });
        }

        Optional<MetaPaimonParent> verifiedParent(OriginalSdkWriteAdmission.PaimonAppend admission) {
            var selection = admission.selection();
            var original = lease.context.original();
            if (!original.root().equals(selection.root()) || !original.seed().sha256().equals(selection.seed().sha256())
                    || !parent().currentReference().equals(selection.revision())
                    || parent().parentSnapshot() != selection.snapshot()
                    || !lease.accepted.map(MetaPaimonParent::publication).equals(selection.parent())) {
                throw new SecurityException("Paimon Worker requested a different parent");
            }
            return lease.accepted;
        }

        OriginalSdkWriteAdmission.PaimonAppend allocation(TaskRequest task) {
            var original = lease.context.original();
            var descriptor = catalog().getDescriptor();
            var session = lease.target.session();
            var output = task.getExecutionOptions().getWrite().getOutputBinding().getConnector();
            if (!original.root().tenant().equals(task.getSecurity().getTenantId())
                    || !session.getUser().equals(task.getSecurity().getPrincipal())
                    || !lease.target.admission().queryId().equals(task.getAttempt().getQueryOrJobId())
                    || !CatalogExecutionBindingFactory.from(descriptor).equals(output.getCatalog())) {
                throw new SecurityException("Paimon task differs from its original INSERT");
            }
            var selection = new PaimonAppendSelection(original.root(), parent().currentReference(),
                    parent().parentSnapshot(), original.seed(), lease.accepted.map(MetaPaimonParent::publication));
            try (var service = lease.factory.acquireService(descriptor.provider(), PaimonCatalogFormat.class)
                    .orElseThrow()) {
                var allocation = service.call(format -> format.allocateWorker(task, original.declaration(), selection));
                var owner = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission()).owner().anchor();
                if (!allocation.original().matchesOriginalOwner(owner.ownerId(), owner.ownerIncarnation(),
                        owner.fencingToken())) {
                    throw new SecurityException("Paimon INSERT owner changed");
                }
                return allocation;
            }
        }

        @Override public void requireIssuedReceipt(TaskRequest task, byte[] bytes) {
            var selected = allocation(task);
            lease.winners.elect(task, selected, bytes);
        }
    }
}
