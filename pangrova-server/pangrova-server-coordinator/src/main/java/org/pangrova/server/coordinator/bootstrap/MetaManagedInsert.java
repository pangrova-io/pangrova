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

import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** A literal INSERT borrows one exact catalog through the original query owner. */
record MetaManagedInsert(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory) implements ManagedInsertAuthority {

    record Original(Target target, Input input, SqlSessionAdmission admission, WriteAuthorizationReceipt authorization,
            String writeOutputSha256, String authorizationSha256) {}

    static Original requireOriginal(NativeWriteCommitTracker tracker, String queryId) {
        var state = tracker.peekWriteState(queryId);
        if (state == null || !(tracker.managedApproval(queryId, state) instanceof Selected selected)
                || !state.authorizationReceipt().equals(selected.receipt())
                || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || state.copyFile() != null || state.cdcSource() != null) {
            throw new SecurityException("Missing original managed INSERT");
        }
        var session = tracker.requireAdmission(queryId, state);
        if (selected.lease().admission != session) throw new SecurityException("Changed managed INSERT admission");
        return new Original(selected.lease().target, selected.current(), session, selected.receipt(),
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
        return new Selected(lease, ManagedInsertAuthority.authorize(target, observation), lease.input);
    }

    static MetaIcebergOriginals requireStaging(Approval approval, String execution, String tableUuid) {
        if (!(approval instanceof Selected selected) || !selected.lease().admission.queryId().equals(execution)
                || !selected.tableUuid().equals(tableUuid)) {
            throw new SecurityException("Rejected output does not belong to its original INSERT");
        }
        return selected.lease().originals();
    }

    private Lease borrow(QuerySession session, ConnectorSession connector, QualifiedTableName name) {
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
        if (!(selected instanceof Lease lease) || lease.admission != admission || !lease.name.equals(name)) {
            throw new SecurityException("Managed INSERT lease changed");
        }
        lease.requireCurrent();
        return lease;
    }

    private Lease open(SqlSessionAdmission admission, ConnectorSession connector, QualifiedTableName name) {
        var access = authorize(admission, name);
        var catalog = access.catalog(name.catalog()).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow();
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
        MetaIcebergOriginals.decoder().bind(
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
            return new Lease(admission, name, target, input, handle, handle.getMetadata(connector), factory);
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

    private CoordinatorMetaCatalogAuthority.Access authorize(SqlSessionAdmission admission, QualifiedTableName name) {
        var user = admission.foregroundProof().orElseThrow().identity();
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        if (!binding.subject().principal().equals(user.principal())
                || !binding.owner().anchor().executionId().equals(admission.queryId())
                || !binding.subject().tenant().equals(admission.state().owner().tenantId())) {
            throw new SecurityException("Managed INSERT lacks its original session authority");
        }
        return catalogs.insertAccess(user, binding.subject().tenant(), name.catalog(), name.schema());
    }

    private final class Lease implements ConnectorMetadataLease {
        private final SqlSessionAdmission admission;
        private final QualifiedTableName name;
        private final Target target;
        private final Input input;
        private final ConnectorCatalogHandle handle;
        private final ConnectorMetadata metadata;
        private final PluginConnectorHandleFactory factory;
        private boolean closed;
        private boolean connectorClosed;

        Lease(SqlSessionAdmission admission, QualifiedTableName name, Target target, Input input,
                ConnectorCatalogHandle handle, ConnectorMetadata metadata, PluginConnectorHandleFactory factory) {
            this.admission = admission;
            this.name = name;
            this.target = target;
            this.input = input;
            this.handle = handle;
            this.metadata = metadata;
            this.factory = factory;
        }

        Input requireCurrent() {
            var access = authorize(admission, name);
            var catalog = access.catalog(name.catalog()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (access.revision() != target.authorizationRevision() || !catalog.matches(handle.getDescriptor())) {
                throw new SecurityException("Managed INSERT authorization changed");
            }
            var found = access.runtime().managedIcebergCatalogAuthority().inputs().read(target,
                    Optional.of(input.uuid()), Optional.of(input.snapshot()), Optional.empty(),
                    access.deadline(), access.workflow());
            var current = sameInput(input, found);
            access.requireLive();
            return current;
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

        @Override public void requireIssuedReceipt(org.pangrova.protocol.v2.TaskRequest request, byte[] bytes) {
            // The tracker owns the original request. Its detached approval was signed and sent after registration.
            IcebergWriteTaskContract.prefix(request);
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(request);
            var target = lease.target;
            var output = request.getExecutionOptions().getWrite().getOutputBinding().getConnector();
            var handle = output.getOutputHandle().getPayloadChecksum().getDigest();
            var allocation = new IcebergIssuedWrite(seal,
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(target.catalog(),
                            target.incarnation(), target.catalogRevision()),
                    target.tenant(), target.schema(), target.table(), current.uuid(), snapshotId(),
                    current.metadata().provider(), new CatalogObjectMembership.Scope(
                            current.metadata().scopeSha256(), current.table().location()),
                    java.util.HexFormat.of().formatHex(handle.toByteArray()));
            var evidence = IcebergWorkerWriteReceipt.decode(bytes);
            evidence.requireOperation(IcebergPublicationOperation.APPEND);
            evidence.requireAllocation(allocation);
        }
        @Override public Selected requireCurrent() {
            return new Selected(lease, receipt, lease.requireCurrent());
        }
    }
}
