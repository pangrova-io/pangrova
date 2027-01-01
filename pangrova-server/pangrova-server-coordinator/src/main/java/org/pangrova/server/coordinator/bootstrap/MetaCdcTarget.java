package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.streaming.CdcWriteAuthority.CdcWritePlan;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.streaming.api.checkpoint.StreamState;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** A single stream append holds the connector for the exact authorized Iceberg head through publication. */
record MetaCdcTarget(MetaManagedInsert deployment, Scope scope, Target target, Input parent,
        ConnectorCatalogHandle handle, PluginConnectorHandleFactory factory, ConnectorMetadata metadata,
        ConnectorSession session, CdcWritePlan plan) implements MetaCdcSink {

    static CoordinatorMetaCatalogAuthority.Access access(MetaManagedInsert deployment, Scope scope,
            String catalog, String schema) {
        var actor = new UserIdentity(scope.principal(), Set.of(), Map.of("tenant_id", scope.tenant()), Instant.now());
        var access = deployment.catalogs().insertAccess(actor, scope.tenant(), catalog, schema);
        if (access.revision() != scope.authorizationRevision()) throw new SecurityException("CDC permission changed");
        deployment.projection().requireCurrent(scope.tenant(), List.of(access.catalog(catalog).orElseThrow()));
        return access;
    }

    static MetaCdcTarget open(MetaManagedInsert deployment, Scope scope, StreamState stream) {
        if (stream.targetKind() != CdcTargetKind.BUSINESS_ROWS
                || !CdcWriteAuthority.privileges(stream).equals(Set.of(Privilege.INSERT))
                || !scope.tenant().equals(stream.tenantId()) || !scope.principal().equals(stream.creatorIdentity())) {
            throw new SecurityException("CDC requires its original append-only stream creator");
        }
        var table = QualifiedTableName.resolve(List.of(stream.targetTable().split("\\.", -1)));
        var access = access(deployment, scope, table.catalog(), table.schema());
        var catalog = access.catalog(table.catalog()).orElseThrow();
        var descriptor = deployment.projection().getCatalogDescriptor(table.catalog()).filter(catalog::matches)
                .orElseThrow();
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            throw new SecurityException("Missing managed Iceberg CDC ownership");
        }
        var target = new Target(scope.tenant(), scope.principal(), scope.authorizationRevision(), table.catalog(),
                catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var observed = access.runtime().managedIcebergCatalogAuthority().inputs().writeParent(target,
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        // A valid ordinary append grant alone cannot satisfy the scheduled CDC task contract.
        // Reject before acquiring the stable occurrence for this source offset.
        if (!(observed instanceof Input input) || !input.supportsCdcAppend(java.time.Instant.now())) {
            throw new SecurityException("CDC requires its exact signed and unrestricted published roster");
        }
        var session = StreamConnectorSession.sessionFor(stream);
        return deployment.openConnector(access, descriptor, (handle, factory) -> {
            var metadata = handle.getMetadata(session);
            var plan = CdcWriteAuthority.allocate(stream, handle, metadata, session, request -> {
                access.requireLive();
                if (request.session() != session || !"INSERT".equals(request.writeMode())
                        || !table.equals(request.table())
                        || !request.requiredWritePrivileges().equals(Set.of(Privilege.INSERT))) {
                    throw new SecurityException("CDC target allocation changed");
                }
                return ManagedInsertAuthority.authorize(table, new WritePolicyObservation(
                        request.observedReadPermissions(), request.requiredWritePrivileges(),
                        request.compiledDeclaration(), Optional.empty()));
            });
            if (metadata.requiresPublicationClaim() || plan.outputHandle().requiresOriginalSdkPublication()
                    || !plan.outputHandle().tableIdentity().orElseThrow().formatTableUuid().equals(input.uuid().toString())
                    || plan.outputHandle().writeBaseSnapshotId().orElse(-1L) != input.snapshot().snapshotId()) {
                throw new SecurityException("CDC write allocation differs from the authorized parent");
            }
            var selected = new MetaCdcTarget(deployment, scope, target, input, handle, factory, metadata, session, plan);
            selected.requireCurrent();
            return selected;
        });
    }

    Input requireCurrent() {
        var access = access(deployment, scope, target.catalog(), target.schema());
        var catalog = access.catalog(target.catalog()).orElseThrow();
        if (!catalog.matches(handle.getDescriptor()) || catalog.revision() != target.catalogRevision()
                || !catalog.incarnationId().equals(target.incarnation())) {
            throw new SecurityException("CDC catalog binding was replaced");
        }
        var current = access.runtime().managedIcebergCatalogAuthority().inputs().writeParent(target,
                Optional.of(parent.uuid()), Optional.of(parent.snapshot()), access.deadline(), access.workflow());
        var verified = MetaManagedInsert.sameInput(parent, current);
        if (!verified.writeProof().equals(parent.writeProof())) {
            throw new SecurityException("CDC parent write proof changed");
        }
        access.requireLive();
        return verified;
    }

    private void requireReceipt(TaskRequest issued, CdcPreparedExecution prepared) {
        var seal = CanonicalTaskAdmissionSeals.create(issued);
        var entry = prepared.intent();
        var fragments = entry.fragments();
        if (prepared.joinedTasks().size() != 1 || fragments.size() != 1
                || !prepared.joinedTasks().get(0).attemptSha256()
                        .equals(Sha256Digests.sha256Hex(issued.getAttempt().toByteArray()))
                || !issued.getCdcIngest().getWrite().equals(plan.writeBinding())) {
            throw new SecurityException("CDC receipt differs from its issued task and output");
        }
        var digest = plan.writeBinding().getConnector().getOutputHandle().getPayloadChecksum().getDigest();
        var allocation = new IcebergIssuedWrite(seal, new SourceCatalogDeployment(target.catalog(),
                target.incarnation(), target.catalogRevision()), target.tenant(), target.schema(), target.table(),
                parent.uuid(), parent.snapshot().snapshotId(), parent.metadata().provider(),
                new CatalogObjectMembership.Scope(parent.metadata().scopeSha256(), parent.table().location()),
                java.util.HexFormat.of().formatHex(digest.toByteArray()));
        var evidence = entry.cdcSource().eventTimeEvidence().orElseThrow().ranges();
        var fragment = fragments.get(0);
        if (evidence.size() != 1) throw new SecurityException("Expected one issued CDC range");
        if (evidence.get(0).decodedEnvelopes() == 0) {
            if (!java.util.Arrays.equals(IcebergEmptyAppendReceipt.issued(allocation).encode(), fragment)) {
                throw new SecurityException("Missing typed CDC empty append receipt");
            }
        } else {
            var receipt = IcebergWorkerWriteReceipt.decode(fragment);
            receipt.requireOperation(IcebergPublicationOperation.APPEND);
            receipt.requireAllocation(allocation);
        }
    }

    @Override public java.util.UUID stableId() { return parent.uuid(); }
    @Override public String physicalId() { return stableId().toString(); }
    @Override public long version() { return parent.snapshot().snapshotId(); }

    @Override
    public void prepare(MetaScheduledCdc scheduled, MetaScheduledCdc.Grant grant, TaskRequest request) {
        scheduled.prepare(grant, request, target, requireCurrent());
    }

    @Override
    public MetaWriteJournal.Selected publish(MetaScheduledCdc.Grant grant, CdcPreparedExecution prepared,
            MetaWriteQualityGate quality, MetaWriteJournal journal, TaskRequest issued) {
        requireReceipt(issued, prepared);
        var entry = prepared.intent();
        var table = new SchemaTableName(target.schema(), target.table());
        if (!entry.authorizationReceipt().equals(plan.authorizationReceipt())
                || entry.baseSnapshotId() != parent.snapshot().snapshotId()
                || !entry.queryId().equals(grant.anchor().executionId())) {
            throw new SecurityException("Different CDC intent or execution");
        }
        requireCurrent();
        var authorization = quality.authorizeCdc(grant, entry, table);
        var accepted = authorization.permit().original();
        if (!accepted.scope().tableUuid().equals(parent.uuid())
                || accepted.expectedHeadRevision() != parent.snapshot().headRevision()
                || accepted.scope().authorizationRevision() != scope.authorizationRevision()
                || accepted.catalogRevision() != target.catalogRevision()
                || !accepted.scope().catalogIncarnation().equals(target.incarnation())) {
            throw new SecurityException("CDC table identity changed before publication");
        }
        var proposed = journal.recordCdc(prepared, authorization);
        requireCurrent();
        metadata.finishDistributedWrite(session, plan.outputHandle(), entry.fragments(),
                entry.commitContext().withPublication(proposed));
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
