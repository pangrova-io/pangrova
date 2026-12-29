package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.GeneratedColumns;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Keep each exact model and its original SDK parent with the query-owned INSERT lease. */
record MetaGeneratedWrite(GeneratedColumns columns, MetadataObject parent, List<ModelSnapshot> models,
        TablePermission source) {
    static MetaGeneratedWrite bind(Map<String, String> properties, CoordinatorMetaCatalogAuthority.Access access,
            String principal, MetadataObject parent, QualifiedTableName table, IcebergInputReader.Input input) {
        var definition = TableDeclarationCompiler.generatedDeclaration(properties).orElseThrow();
        var fields = definition.columns().getDefinitionsList().stream()
                .flatMap(d -> d.getSourceColumnsList().stream())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        var masks = input.columns().stream().filter(c -> c.readable() && fields.contains(c.name()) && !c.requiresMask())
                .collect(java.util.stream.Collectors.toUnmodifiableMap(IcebergInputReader.Column::name,
                        IcebergInputReader.Column::mask));
        if (input.snapshot().writePolicy().isEmpty() || fields.isEmpty() || !fields.equals(masks.keySet())
                || input.rowFilter().isPresent()) {
            throw new SecurityException("Missing explicit unfiltered SELECT for generated source columns");
        }
        var source = new TablePermission(table, fields, Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(input.rowFilter(), masks));
        var models = new ArrayList<ModelSnapshot>();
        var columns = MetaGeneratedColumns.bind(properties, name -> {
            var row = access.runtime().embeddingAuthority().read(access.tenant(), principal, Optional.of(name),
                    false, access.deadline(), access.workflow())
                    .orElseThrow(() -> new AuthorizationDeniedException("Generated INSERT requires USAGE_MODEL"))
                    .stream().findFirst().orElseThrow(() -> new ModelNotFoundException(name));
            var id = row.getIncarnation().asReadOnlyByteBuffer();
            models.add(new ModelSnapshot(name, new java.util.UUID(id.getLong(), id.getLong()).toString(),
                    row.getVersion(), row.getDeploymentVersion(),
                    HexFormat.of().formatHex(row.getDeploymentSignature().toByteArray())));
            return row;
        }).orElseThrow(() -> new SecurityException("Missing original generated declaration"));
        return new MetaGeneratedWrite(columns, parent, List.copyOf(models), source);
    }
}
