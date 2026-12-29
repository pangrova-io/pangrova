package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonInitialInsert;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Initial;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** One statement's verified empty parent. Publication still requires an independently issued SDK write. */
final class MetaPaimonInsert implements MetaManagedInsert.StatementLease {
    private final Target target;
    private final PaimonInitialInsert context;
    private final PluginConnectorHandleFactory factory;
    private final ConnectorCatalogHandle handle;
    private final ConnectorMetadata metadata;
    private final long authorizationRevision;
    private boolean handleReleased;
    private boolean closed;

    private MetaPaimonInsert(Target target, PaimonInitialInsert context, PluginConnectorHandleFactory factory,
            ConnectorCatalogHandle handle, ConnectorMetadata metadata, long authorizationRevision) {
        this.authorizationRevision = authorizationRevision;
        this.target = target;
        this.context = context;
        this.factory = factory;
        this.handle = handle;
        this.metadata = metadata;
    }

    static MetaPaimonInsert open(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor, Access access) {
        var target = new Target(authority, admission, session, name, descriptor);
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
            var initial = new Initial(schema.root(), revision(row), schema.seed(), declaration);
            var context = new PaimonInitialInsert(initial, session, () -> target.verify(row));
            handle = factory.openInitialInsert(descriptor, context);
            return new MetaPaimonInsert(target, context, factory, handle, handle.getMetadata(session),
                    row.authorizationRevision());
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

    static UUID revision(Schema row) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova.paimon.unpublished.v1");
        Sha256Digests.updateUtf8Frame(digest, row.declarationSha256());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(row.schemaId()));
        Sha256Digests.updateUtf8Frame(digest, row.fingerprint());
        Sha256Digests.updateUtf8Frame(digest, row.schemaSha256());
        return PaimonCreateDeclaration.uuid(digest);
    }

    private record Target(MetaManagedInsert authority, SqlSessionAdmission admission, ConnectorSession session,
            QualifiedTableName name, CatalogDescriptor descriptor) {
        MetaPaimonTables.Selection select(Access access) {
            var scope = ConnectorMetadataScope.require(session.getQueryAuthority().orElseThrow());
            var projection = authority.projection();
            var catalog = access.catalog(name.catalog()).filter(c -> c.matches(descriptor)).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (scope.isClosed() || !scope.queryId().equals(admission.queryId())
                    || !admission.foregroundProof().orElseThrow().identity().principal().equals(session.getUser())
                    || !access.tenant().equals(session.getProperties().get("tenant_id"))) {
                throw new SecurityException("Paimon INSERT lost its original SQL admission");
            }
            return new MetaPaimonTables.Selection(access, session.getUser(), name, descriptor, projection,
                    projection.requirePaimonNamespace(descriptor));
        }

        Schema read(MetaPaimonTables.Selection selection) {
            var grant = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            return selection.read(SchemaPurpose.APPEND, selection.limit(grant));
        }

        void verify(Schema original) {
            var row = read(select(authority.authorize(admission, name)));
            if (row.authorizationRevision() != original.authorizationRevision()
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
                || authorizationRevision != access.revision()
                || !access.tenant().equals(context.original().root().tenant())) {
            throw new SecurityException("Paimon INSERT planning authority changed");
        }
        return metadata.describeNamedTable(target.session(), new SchemaTableName(table.schema(), table.table()))
                .orElseThrow();
    }

    @Override public ConnectorMetadata metadata() { return metadata; }

    @Override public Approval select(WriteAuthorizationReceipt receipt) {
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

    record Selected(MetaPaimonInsert lease, WriteAuthorizationReceipt receipt) implements Approval {
        @Override public ConnectorCatalogHandle catalog() { return lease.handle; }
        @Override public ConnectorMetadata metadata() { return lease.metadata; }
        @Override public long snapshotId() { return -1; }
        @Override public String tableUuid() { return lease.context.original().root().tableUuid().toString(); }

        @Override public Selected requireCurrent() {
            lease.verify(lease.target.admission(), lease.target.name());
            return this;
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
            var selection = new PaimonAppendSelection(original.root(), original.revision(), 0,
                    original.seed(), Optional.empty());
            try (var service = lease.factory.acquireService(descriptor.provider(), PaimonCatalogFormat.class)
                    .orElseThrow()) {
                return service.call(format -> format.allocateWorker(task, original.declaration(), selection));
            }
        }

        @Override public void requireIssuedReceipt(TaskRequest task, byte[] bytes) {
            allocation(task).requireReceipt(bytes);
        }
    }
}
