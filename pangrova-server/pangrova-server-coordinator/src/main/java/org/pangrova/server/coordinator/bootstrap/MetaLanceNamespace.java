package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceNamespaceClient;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;

/** Resolve the exact namespace and physical identity before committing an original Lance DDL. */
record MetaLanceNamespace(MetaCatalogDeploymentProjection projection) {
    void create(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            String catalog, String schema, boolean ifNotExists) {
        change(context, access, catalog, schema, "", ifNotExists);
    }

    void dropEmpty(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            QualifiedTableName table, boolean ifExists) {
        change(context, access, table.catalog(), table.schema(), table.table(), ifExists);
    }

    private void change(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            String catalogName, String schema, String table, boolean conditional) {
        boolean create = table.isEmpty();
        var session = context.session();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        if (!session.tenantId().equals(access.tenant()) || !binding.subject().tenant().equals(access.tenant())
                || !binding.subject().principal().equals(access.principal())
                || !access.canManage(create ? ManagedDdl.CREATE_SCHEMA : ManagedDdl.DROP, catalogName, schema)) {
            throw new AuthorizationDeniedException("Missing Lance namespace grant");
        }
        var catalog = access.catalog(catalogName).orElseThrow();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        var descriptor = projection.getCatalogDescriptor(catalogName).orElseThrow();
        if (!catalog.matches(descriptor) || !"lance".equals(descriptor.provider())
                || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) {
            throw new AuthorizationDeniedException("Expected the selected managed Lance catalog");
        }
        var deadline = access.deadline();
        if (binding.admissionExpiry().isBefore(deadline)) deadline = binding.admissionExpiry();
        var expiry = binding.owner().anchor().expiresAt();
        if (expiry.isBefore(deadline)) deadline = expiry;
        var workflow = access.workflow();
        workflow.limit(deadline);
        var runtime = access.runtime();
        var client = runtime.sourcePublicationAuthority().lanceNamespaces();
        var target = new Name(access.tenant(), access.principal(), access.revision(), catalogName,
                catalog.incarnationId(), catalog.revision(), schema, table);
        var row = client.inspect(runtime.sourceActor(deadline), target,
                create ? Purpose.CREATE_SCHEMA : Purpose.DROP_EMPTY_TABLE, deadline, workflow);
        access.requireLive();
        if (create && row.live()) {
            if (conditional) return;
            throw new SchemaAlreadyExistsException(schema);
        }
        if (!create && row.table().isEmpty()) {
            if (conditional) return;
            throw new CatalogBackendException("Managed Lance table does not exist");
        }
        if (!create && row.table().orElseThrow().version() != 0) {
            throw new CatalogBackendException("Published Lance tables require retained version retirement");
        }
        var intent = new LanceNamespaceClient.Intent(binding.owner(), binding.acceptanceSha256(), row);
        CoordinatorMetaSqlSessionAdmission.attestLanceNamespace(session.sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, workflow);
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) {
            throw new SecurityException("Lance namespace admission changed");
        }
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
        client.apply(intent, deadline, workflow);
    }
}
