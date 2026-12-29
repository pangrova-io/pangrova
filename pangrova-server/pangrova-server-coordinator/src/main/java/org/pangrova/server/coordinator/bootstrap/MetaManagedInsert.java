package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataLease;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Target;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** A literal INSERT borrows one exact catalog through the original query owner. */
record MetaManagedInsert(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory,
        Optional<IcebergOriginalSdkWriteDeployment> privateRole,
        Optional<PaimonOriginalSdkWriteDeployment> paimonRole) implements ManagedInsertAuthority {

    record Original(Target target, Input input, SqlSessionAdmission admission, WriteAuthorizationReceipt authorization,
            String writeOutputSha256, String authorizationSha256) {}

    /** A private Worker can recover only its approved metadata parent from the registered task. */
    static IcebergOriginalReadExchange readExchange(CoordinatorTaskTracker tasks, NativeWriteCommitTracker writes) {
        return new IcebergOriginalReadExchange(tasks::getTaskRequest, tasks::getWorkerForTask, request -> {
            var id = request.getAttempt().getQueryOrJobId();
            var selected = accepted(writes, id, writes.peekWriteState(id));
            var allocation = selected.allocation(request);
            var parent = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(selected.lease().admission);
            var grant = parent.owner().anchor();
            if (!grant.executionId().equals(id) || !allocation.matchesOriginalOwner(
                    grant.ownerId(), grant.ownerIncarnation(), grant.fencingToken())) {
                throw new SecurityException("Changed original Worker write owner");
            }
            return new OriginalSdkWriteAdmission.Iceberg(allocation);
        }, original -> {
            var issued = original.allocation();
            var selected = accepted(writes, issued.executionId(), writes.peekWriteState(issued.executionId()));
            var input = selected.current();
            var identity = new IcebergOriginalWriteParent.Identity(input.uuid(), input.table().location(),
                    input.table().metadataLocation(), input.snapshot().snapshotId(), selected.lease().sequence,
                    input.signedRosterSha256().orElseThrow());
            var metadata = new CatalogObjectMembership.ExactReceipt(identity.metadataUri(),
                    input.metadata(), input.metadataSha256());
            return new IcebergOriginalWriteParent(identity, metadata);
        });
    }

    private static Selected accepted(NativeWriteCommitTracker tracker, String queryId,
            NativeWriteCommitTracker.WriteCommitState state) {
        if (state == null || !(tracker.managedApproval(queryId, state) instanceof Selected selected)
                || !state.authorizationReceipt().equals(selected.receipt())
                || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || state.copyFile() != null || state.cdcSource() != null) {
            throw new SecurityException("Missing original managed INSERT");
        }
        var session = tracker.requireAdmission(queryId, state);
        if (selected.lease().admission != session) throw new SecurityException("Changed managed INSERT admission");
        return selected;
    }

    static Original requireOriginal(NativeWriteCommitTracker tracker, String queryId) {
        var state = tracker.peekWriteState(queryId);
        var selected = accepted(tracker, queryId, state);
        return new Original(selected.lease().target, selected.current(), selected.lease().admission, selected.receipt(),
                Sha256Digests.sha256Hex(state.writeOutputBinding()),
                ManagedInsertAuthority.authorizationSha256(selected.receipt()));
    }

    @Override
    public ConnectorMetadata metadata(QuerySession session, ConnectorSession connector, QualifiedTableName target) {
        return borrow(session, connector, target).metadata();
    }

    @Override
    public Approval select(QuerySession session, ConnectorSession connector,
            QualifiedTableName target, WritePolicyObservation observation) {
        var lease = borrow(session, connector, target);
        return lease.select(ManagedInsertAuthority.authorize(target, observation));
    }

    static MetaIcebergOriginals requireStaging(Approval approval, String execution, String tableUuid) {
        if (!(approval instanceof Selected selected) || !selected.lease().admission.queryId().equals(execution)
                || !selected.tableUuid().equals(tableUuid)) {
            throw new SecurityException("Rejected output does not belong to its original INSERT");
        }
        return selected.lease().originals();
    }

    sealed interface StatementLease extends ConnectorMetadataLease permits Lease, MetaPaimonInsert {
        void verify(SqlSessionAdmission session, QualifiedTableName table);
        Approval select(WriteAuthorizationReceipt receipt);
    }

    private StatementLease borrow(QuerySession session, ConnectorSession connector, QualifiedTableName name) {
        var admission = session.sqlSessionAdmission().orElseThrow();
        var owner = ConnectorMetadataScope.require(connector.getQueryAuthority().orElseThrow());
        if (owner.isClosed() || !session.queryId().equals(owner.queryId())
                || !session.queryId().equals(admission.queryId()) || session.internalMaterializationExecution()
                || session.stageImportWrite().isPresent()
                || !session.userIdentity().principal().equals(connector.getUser())
                || !session.tenantId().equals(connector.getProperties().get("tenant_id"))) {
            throw new SecurityException("Managed INSERT lost its authenticated parent");
        }
        var selected = owner.acquireMetadata(name.catalog(), () -> open(admission, connector, name));
        if (!(selected instanceof StatementLease lease)) {
            throw new SecurityException("Managed INSERT lease changed");
        }
        lease.verify(admission, name);
        return lease;
    }

    private StatementLease open(SqlSessionAdmission admission, ConnectorSession connector, QualifiedTableName name) {
        var access = authorize(admission, name);
        var catalog = access.catalog(name.catalog()).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches).orElseThrow();
        if (MetaCatalogDeploymentProjection.managedPaimon(descriptor)) {
            return MetaPaimonInsert.open(this, admission, connector, name, descriptor, access);
        }
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            throw new SecurityException("Unsupported managed INSERT deployment");
        }
        privateRole.ifPresent(role -> role.requireQualified(descriptor, access.tenant()));
        var target = new Target(access.tenant(), connector.getUser(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), name.schema(), name.table());
        var data = access.runtime().managedIcebergCatalogAuthority().inputs().read(target, Optional.empty(),
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (!(data instanceof Input input) || input.signedRosterSha256().isEmpty()
                || input.rowFilter().isPresent() || input.columns().isEmpty()
                || input.columns().stream().anyMatch(column -> !column.readable() || column.requiresMask())) {
            throw new SecurityException("Managed INSERT requires the exact unrestricted input");
        }
        var binding = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, input);
        var fields = input.columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var decoder = MetaIcebergOriginals.decoder();
        var selection = decoder.bind(
                new org.pangrova.connector.api.metadata.table.SchemaTableName(name.schema(), name.table()),
                input.uuid(), input.table().location(), input.snapshot().snapshotId(), fields, binding.primary());
        access.requireLive();
        var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(), secrets,
                ignored -> Optional.empty(), ignored -> Optional.empty(), pluginDirectory,
                ignored -> Optional.empty(), ignored -> Optional.empty(), ignored -> Optional.empty(),
                ignored -> Optional.of(new CoordinatorMetaIcebergCatalogAuthority(access.runtime(), descriptor)));
        ConnectorCatalogHandle handle = null;
        try {
            handle = (ConnectorCatalogHandle) factory.create(descriptor);
            return new Lease(admission, name, target, input, decoder.snapshotSequence(selection),
                    handle, handle.getMetadata(connector), factory);
        } catch (RuntimeException | Error failure) {
            try {
                if (handle != null) handle.shutdown();
                factory.shutdown();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    CoordinatorMetaCatalogAuthority.Access authorize(SqlSessionAdmission admission, QualifiedTableName name) {
        var user = admission.foregroundProof().orElseThrow().identity();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        if (!binding.subject().principal().equals(user.principal())
                || !binding.owner().anchor().executionId().equals(admission.queryId())
                || !binding.subject().tenant().equals(admission.state().owner().tenantId())) {
            throw new SecurityException("Managed INSERT lacks its original session authority");
        }
        return catalogs.insertAccess(user, binding.subject().tenant(), name.catalog(), name.schema());
    }

    private final class Lease implements StatementLease {
        private final SqlSessionAdmission admission;
        private final QualifiedTableName name;
        private final Target target;
        private final Input input;
        private final long sequence;
        private final ConnectorCatalogHandle handle;
        private final ConnectorMetadata metadata;
        private final PluginConnectorHandleFactory factory;
        private boolean closed;
        private boolean connectorClosed;

        Lease(SqlSessionAdmission admission, QualifiedTableName name, Target target, Input input, long sequence,
                ConnectorCatalogHandle handle, ConnectorMetadata metadata, PluginConnectorHandleFactory factory) {
            this.admission = admission;
            this.name = name;
            this.target = target;
            this.input = input;
            this.sequence = sequence;
            this.handle = handle;
            this.metadata = metadata;
            this.factory = factory;
        }

        @Override public void verify(SqlSessionAdmission session, QualifiedTableName table) {
            if (session != admission || !table.equals(name)) {
                throw new SecurityException("Managed INSERT lease changed");
            }
            requireCurrent();
        }

        @Override public Approval select(WriteAuthorizationReceipt receipt) {
            return new Selected(this, receipt, input);
        }

        Input requireCurrent() {
            var access = authorize(admission, name);
            var catalog = access.catalog(name.catalog()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (access.revision() != target.authorizationRevision() || !catalog.matches(handle.getDescriptor())) {
                throw new SecurityException("Managed INSERT authorization changed");
            }
            privateRole.ifPresent(role -> role.requireQualified(handle.getDescriptor(), access.tenant()));
            var found = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                    Optional.of(input.uuid()), Optional.of(input.snapshot()), Optional.empty(),
                    access.deadline(), access.workflow());
            var current = sameInput(input, found);
            access.requireLive();
            return current;
        }

        void requireReceiptSize(long bytes) {
            if (privateRole.isPresent() && bytes > privateRole.orElseThrow().spoolLimit()) {
                throw new SecurityException("Worker exceeded the qualified Iceberg output bound");
            }
        }

        MetaIcebergOriginals originals() {
            var selected = requireCurrent();
            var access = authorize(admission, name);
            var catalog = access.catalog(name.catalog()).orElseThrow();
            var descriptor = projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches)
                    .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow();
            if (access.revision() != target.authorizationRevision()
                    || !target.incarnation().equals(catalog.incarnationId())
                    || target.catalogRevision() != catalog.revision()) {
                throw new SecurityException("Rejected INSERT deployment was replaced");
            }
            return MetaIcebergOriginals.open(descriptor.properties(), secrets, access, selected);
        }

        @Override public ConnectorMetadata metadata() { return metadata; }

        @Override
        public synchronized void release() {
            if (closed) return;
            if (!connectorClosed) {
                handle.shutdown();
                connectorClosed = true;
            }
            factory.shutdown();
            closed = true;
        }
    }

    /** Only the expiry may change when revalidating the selected input. */
    static Input sameInput(Input original, IcebergInputReader.Result observation) {
        if (!(observation instanceof Input current) || !original.uuid().equals(current.uuid())
                || !original.snapshot().equals(current.snapshot()) || !original.table().equals(current.table())
                || !original.columns().equals(current.columns()) || current.rowFilter().isPresent()
                || !original.metadata().equals(current.metadata())
                || !original.metadataSha256().equals(current.metadataSha256())
                || !original.membershipSha256().equals(current.membershipSha256())
                || !original.signedRosterSha256().equals(current.signedRosterSha256())
                || !original.members().equals(current.members())) {
            throw new SecurityException("Managed INSERT table changed");
        }
        return current;
    }

    private record Selected(Lease lease, WriteAuthorizationReceipt receipt, Input current) implements Approval {
        @Override public ConnectorCatalogHandle catalog() { return lease.handle; }
        @Override public ConnectorMetadata metadata() { return lease.metadata; }
        @Override public long snapshotId() { return lease.input.snapshot().snapshotId(); }
        @Override public String tableUuid() { return lease.input.uuid().toString(); }

        IcebergIssuedWrite allocation(TaskRequest request) {
            // The tracker owns the original request. Its detached approval was signed and sent after registration.
            IcebergWriteTaskContract.prefix(request);
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            var target = lease.target;
            var output = request.getExecutionOptions().getWrite().getOutputBinding().getConnector();
            var handle = output.getOutputHandle().getPayloadChecksum().getDigest();
            if (!request.getSecurity().getTenantId().equals(target.tenant())
                    || !output.getCatalog().equals(CatalogExecutionBindingFactory.from(catalog().getDescriptor()))) {
                throw new SecurityException("INSERT task differs from the selected tenant or catalog");
            }
            return new IcebergIssuedWrite(seal,
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(target.catalog(),
                            target.incarnation(), target.catalogRevision()),
                    target.tenant(), target.schema(), target.table(), current.uuid(), snapshotId(),
                    current.metadata().provider(), new CatalogObjectMembership.Scope(
                            current.metadata().scopeSha256(), current.table().location()),
                    java.util.HexFormat.of().formatHex(handle.toByteArray()));
        }

        @Override public void requireIssuedReceipt(TaskRequest request, byte[] bytes) {
            var allocation = allocation(request);
            var evidence = IcebergWorkerWriteReceipt.decode(bytes);
            evidence.requireOperation(IcebergPublicationOperation.APPEND);
            evidence.requireAllocation(allocation);
            lease.requireReceiptSize(evidence.object().revision().sizeBytes());
        }
        @Override public Selected requireCurrent() {
            return new Selected(lease, receipt, lease.requireCurrent());
        }
    }
}
