package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.streaming.CdcWriteAuthority.CdcWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.RealtimeEventPostingClient;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** A publisher owns the accepted event base, never an ordinary Lance append capability. */
record MetaEventCdcTarget(Head head, ConnectorCatalogHandle handle, PluginConnectorHandleFactory factory,
        RealtimeCdcWriteMetadata metadata, ConnectorSession session, CdcWritePlan plan) implements MetaCdcSink {
    private static final HexFormat HEX = HexFormat.of();

    record Head(QualifiedTableName name, UUID stableId, AcceptedSourceSnapshot base,
            RealtimeEventPublicationObservation evidence, Scope scope, MetaManagedInsert deployment) {
        void requireCurrent(CatalogDescriptor descriptor) {
            var access = MetaCdcTarget.access(deployment, scope, name.catalog(), name.schema());
            if (!evidence.equals(read(access, descriptor, name))) {
                throw new SecurityException("Committed event head changed");
            }
        }
    }

    /** Compare stable facts only. Every revalidation acquires a fresh authorized read cut. */
    private static RealtimeEventPublicationObservation read(CoordinatorMetaCatalogAuthority.Access access,
            CatalogDescriptor descriptor, QualifiedTableName table) {
        access.catalog(table.catalog()).filter(catalog -> catalog.matches(descriptor)).orElseThrow();
        var call = new RealtimeEventPostingClient.Call(access.runtime().sourceActor(access.deadline()),
                access.deadline(), access.workflow());
        var request = ReadRealtimeEventPublicationRequest.newBuilder().setPrincipal(access.principal())
                .setTenant(access.tenant()).setCatalog(table.catalog()).setSchema(table.schema()).setTable(table.table())
                .setCatalogIncarnation(descriptor.incarnationId()).setCatalogRevision(descriptor.revision())
                .setResolveAuthorizationRevision(access.revision()).build();
        var result = access.runtime().streamDefinitions().eventPostings().read(call, request);
        var row = result.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt()
                .build();
        if (!row.getUri().startsWith("s3://") || row.getMembership().size() != 32 || row.getTableUuid().size() != 16
                || !OrdinaryPublicationStorage.declarationScope(descriptor, row.getUri())
                        .equals(HEX.formatHex(row.getScopeSha256().toByteArray()))) {
            throw new SecurityException("Noncanonical or foreign event store");
        }
        access.requireLive();
        return row;
    }

    static MetaEventCdcTarget open(MetaManagedInsert deployment, Scope scope, StreamState stream,
            NativeDatasetControlBootstrap nativeControl) {
        if (!CdcWriteAuthority.privileges(stream).equals(Set.of(Privilege.INSERT))
                || !scope.tenant().equals(stream.tenantId()) || !scope.principal().equals(stream.creatorIdentity())) {
            throw new SecurityException("Only the original INSERT event stream may allocate an event writer");
        }
        var table = QualifiedTableName.resolve(List.of(stream.targetTable().split("\\.", -1)));
        var access = MetaCdcTarget.access(deployment, scope, table.catalog(), table.schema());
        var descriptor = deployment.projection().getCatalogDescriptor(table.catalog()).orElseThrow();
        if (!"lance".equals(descriptor.provider()) || nativeControl == null
                || !(nativeControl.forCatalog(descriptor).orElseThrow() instanceof RealtimeCdcPublicationControl control)
                || !control.realtimeEventsQualified()) {
            throw new SecurityException("No qualified publisher for this event deployment");
        }
        var row = read(access, descriptor, table);
        var id = row.getTableUuid().asReadOnlyByteBuffer();
        var stable = new UUID(id.getLong(), id.getLong());
        String membership = HEX.formatHex(row.getMembership().toByteArray());
        var base = new AcceptedSourceSnapshot(descriptor.sourceDeclaration().deployment(), scope.tenant(),
                row.getTableId(), row.getGeneration(), row.getUri(), row.hasMergedData() ? 3 : 2,
                "_pangrova/prepared/" + membership + ".manifest", row.getManifest().getSha256().toByteArray(),
                row.getSchemaSha256().toByteArray(), row.getManifest().getSizeBytes(), "V2", membership,
                descriptor.revision(), HEX.formatHex(row.getScopeSha256().toByteArray()));
        var head = new Head(table, stable, base, row, scope, deployment);
        var session = StreamConnectorSession.sessionFor(stream);
        return deployment.openConnector(access, descriptor, (handle, factory) -> {
            try (var lease = factory.acquireService(descriptor.provider(), LanceDeclarationFormat.class).orElseThrow()) {
                var name = new SchemaTableName(table.schema(), table.table());
                var metadata = lease.call(format -> format.events(name, base, row.getRows(), row.getStore(),
                        session, control, () -> head.requireCurrent(descriptor)));
                var plan = CdcWriteAuthority.allocate(stream, handle, metadata, session, request -> {
                    if (request.session() != session || !RealtimeCdcOutputHandle.MODE.equals(request.writeMode())
                            || !table.equals(request.table()) || !request.requiredWritePrivileges().equals(Set.of(Privilege.INSERT))) {
                        throw new SecurityException("Event task changed its grant");
                    }
                    return ManagedInsertAuthority.authorize(table, new WritePolicyObservation(
                            request.observedReadPermissions(), request.requiredWritePrivileges(),
                            request.compiledDeclaration(), Optional.empty()));
                });
                if (!(metadata instanceof RealtimeCdcWriteMetadata events)
                        || !(plan.outputHandle() instanceof RealtimeCdcOutputHandle output)
                        || !output.eventAllocation().matchesAcceptedBase(base)
                        || !row.getStore().equals(output.eventAllocation().eventStoreIncarnation())) {
                    throw new SecurityException("Event allocation changed");
                }
                return new MetaEventCdcTarget(head, handle, factory, events, session, plan);
            }
        });
    }

    @Override public UUID stableId() { return head.stableId(); }
    @Override public String physicalId() { return head.base().tableId(); }
    @Override public long version() { return head.base().version(); }

    @Override
    public void prepare(MetaScheduledCdc scheduled, MetaScheduledCdc.Grant grant, TaskRequest request) {
        var task = request.getCdcIngest();
        if (!task.hasRealtimeOutput() || !task.getWrite().equals(plan.writeBinding())
                || !physicalId().equals(task.getTargetTableUuid()) || !stableId().equals(grant.tableUuid())
                || version() != task.getBaseSnapshotId() || !grant.anchor().executionId()
                        .equals(request.getAttempt().getQueryOrJobId())
                || grant.controlEpoch() != request.getAttempt().getControlEpoch()
                || !request.getAttempt().hasWorkerExecutionIdentity()) {
            throw new SecurityException("Wrong event publication assignment");
        }
        // CoordinatorReadTaskApproval seals the exact bound assignment in the event window before send.
        head.requireCurrent(handle.getDescriptor());
    }

    @Override
    public MetaWriteJournal.Selected publish(MetaScheduledCdc.Grant grant, CdcPreparedExecution prepared,
            MetaWriteQualityGate quality, MetaWriteJournal journal, TaskRequest issued) {
        var entry = prepared.intent();
        if (prepared.joinedTasks().size() != 1 || !prepared.joinedTasks().get(0).attemptSha256()
                .equals(Sha256Digests.sha256Hex(issued.getAttempt().toByteArray()))
                || !issued.getCdcIngest().getWrite().equals(plan.writeBinding())) {
            throw new SecurityException("Foreign event task join");
        }
        head.requireCurrent(handle.getDescriptor());
        var name = new SchemaTableName(head.name().schema(), head.name().table());
        var authorization = quality.authorizeCdc(grant, entry, name, Optional.of(this));
        var proposed = journal.recordCdc(prepared, authorization);
        metadata.finishRealtimeCdcEvents(session, (RealtimeCdcOutputHandle) plan.outputHandle(),
                entry.fragments(), entry.commitContext().withPublication(proposed));
        proposed.requireCommitted();
        return proposed;
    }

    @Override
    public void close() {
        try {
            handle.shutdown();
        } finally {
            factory.shutdown();
        }
    }
}
