package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceNamespaceClient;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.metastore.client.TableRenameTarget;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Optional;

/** Resolve the exact namespace and physical identity before committing an original Lance DDL. */
record MetaLanceNamespace(MetaCatalogDeploymentProjection projection) {
    void create(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            String catalog, String schema, boolean ifNotExists) {
        change(context, access, catalog, schema, "", Optional.empty(), ifNotExists);
    }

    void changeTable(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            QualifiedTableName table, Optional<TableRenameTarget> destination, boolean ifExists) {
        change(context, access, table.catalog(), table.schema(), table.table(), destination, ifExists);
    }

    private void change(StatementExecutionContext context, CoordinatorMetaCatalogAuthority.Access access,
            String catalogName, String schema, String table, Optional<TableRenameTarget> destination, boolean conditional) {
        boolean create = table.isEmpty();
        var privilege = create ? ManagedDdl.CREATE_SCHEMA
                : destination.isPresent() ? ManagedDdl.RENAME_TABLE : ManagedDdl.DROP;
        var session = context.session();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        if (!session.tenantId().equals(access.tenant()) || !binding.subject().tenant().equals(access.tenant())
                || !binding.subject().principal().equals(access.principal())
                || !access.canManage(privilege, catalogName, schema)
                || destination.isPresent() && (create || conditional
                        || !access.canManage(ManagedDdl.RENAME_TABLE, catalogName, destination.orElseThrow().schema())
                        || !access.canManage(ManagedDdl.CREATE_TABLE, catalogName, destination.orElseThrow().schema()))) {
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
        var purpose = create ? Purpose.CREATE_SCHEMA
                : destination.isPresent() ? Purpose.RENAME_TABLE : Purpose.DROP_TABLE;
        var row = client.inspect(runtime.sourceActor(deadline), target, purpose, deadline, workflow);
        access.requireLive();
        if (create && row.live()) {
            if (conditional) return;
            throw new SchemaAlreadyExistsException(schema);
        }
        if (!create && row.table().isEmpty()) {
            if (conditional) return;
            throw new CatalogBackendException("Managed Lance table does not exist");
        }
        var intent = new LanceNamespaceClient.Intent(binding.owner(), binding.acceptanceSha256(), row, destination);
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
