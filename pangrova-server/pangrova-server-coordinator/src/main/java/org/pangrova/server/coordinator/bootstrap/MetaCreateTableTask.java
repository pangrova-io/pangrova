package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** Dispatch by the selected deployment. Only the original statement can open a publishing SDK handle. */
record MetaCreateTableTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory, MetaPaimonCreateTask paimon,
        MetaLanceCreation lance, MetaPaimonPrivateCreation privateCreation)
        implements MetadataTask<CreateTableStatement> {
    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        var session = context.session();
        var target = StatementTableTargets.resolve(statement, session);
        var selected = projection.getCatalogDescriptor(target.catalog()).orElseThrow();
        if (MetaCatalogDeploymentProjection.managedPaimon(selected)) return paimon.execute(statement, context);
        if ("paimon".equals(selected.provider()) && selected.deploymentUse()
                == org.pangrova.metadata.api.enums.CatalogDeploymentUse.PRIVATE_RETAINED_METADATA) {
            return paimon.executePrivate(statement, context, privateCreation.claim(context), selected);
        }
        boolean managedLance = "lance".equals(selected.provider())
                && MetaCatalogDeploymentProjection.supportsNameListing(selected);
        if (!managedLance && !MetaCatalogDeploymentProjection.managedIceberg(selected)) {
            throw new SecurityException("Expected a managed table deployment");
        }
        MetaTableLifecycle.requireForeground(context, target);
        return createManaged(statement, context, target, selected);
    }

    private StatementResult createManaged(CreateTableStatement statement, StatementExecutionContext context,
            QualifiedTableName target, CatalogDescriptor selected) {
        var state = context.stateMachine();
        var session = context.session();
        try (var operation = state.connectorAuthority().enterOperation()) {
            CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
            if (statement.ifNotExists() || statement.useZOrder() || statement.tableName().parts().size() != 3
                    || statement.columns().stream().anyMatch(column -> column.defaultValue().isPresent())) {
                throw new IllegalArgumentException("Expected an explicit managed CREATE TABLE");
            }
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var access = authority.read(session.userIdentity());
            if (!session.tenantId().equals(access.tenant())
                    || !access.canManage(ManagedDdl.CREATE_TABLE, target.catalog(), target.schema())) {
                throw new AuthorizationDeniedException("Managed CREATE_TABLE requires the current schema grant");
            }
            var catalog = access.catalog(target.catalog()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (!catalog.matches(selected)) throw new SecurityException("Managed deployment changed");
            var definition = TableDeclarationCompiler.compile(
                    new SchemaTableName(target.schema(), target.table()), statement);
            if ("lance".equals(selected.provider())) {
                if (CdcTargetKind.fromProperties(definition.properties()) == CdcTargetKind.EVENT_TABLE) {
                    requireRealtimeEvent(statement, definition);
                } else if (!statement.primaryKeyColumns().isEmpty() || !statement.sortColumns().isEmpty()
                        || statement.comment().isPresent() || statement.columns().stream()
                        .anyMatch(column -> !column.nullable() || column.embeddingSpec().isPresent())) {
                    throw new IllegalArgumentException("Unsupported Lance declaration constraints");
                }
                lance.publish(context, binding, selected, access, definition);
                return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
            }
            var generated = MetaGeneratedColumns.select(definition.properties(), access, binding.subject().principal());
            var creation = new MetaIcebergCreation(context, binding, target, access, generated,
                    (root, uri) -> MetaIcebergOriginals.capture(selected.properties(), secrets, access, root, uri),
                    (root, uri, bytes, authorize, deadline, requireCurrent) -> MetaIcebergOriginals.createOrdinary(
                            selected.properties(), secrets, access, root, uri, bytes, authorize, deadline, requireCurrent));
            publish(definition, creation, selected);
            return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
        }
    }

    /** Nullability and key syntax are lost by the connector column projection. Check the admitted AST first. */
    static void requireRealtimeEvent(CreateTableStatement statement, ConnectorTableMetadata definition) {
        var columns = RealtimeCdcEventSchema.columns();
        if (!statement.primaryKeyColumns().equals(List.of("event_id"))
                || !statement.partitionColumns().isEmpty() || !statement.sortColumns().isEmpty()
                || statement.comment().isPresent()
                || !definition.properties().equals(java.util.Map.of(
                        CdcTargetKind.PROPERTY, CdcTargetKind.EVENT_TABLE.name(), "primary-key", "event_id"))
                || !definition.columns().equals(RealtimeCdcEventSchema.names())
                || statement.columns().size() != columns.size()) {
            throw new IllegalArgumentException("Expected the ordered realtime event schema and PRIMARY KEY (event_id)");
        }
        for (int index = 0; index < columns.size(); index++) {
            var expected = columns.get(index);
            var actual = statement.columns().get(index);
            if (actual.nullable() != expected.nullable() || actual.embeddingSpec().isPresent()
                    || definition.typedColumns().get(index).type() != expected.type()) {
                throw new IllegalArgumentException("Invalid realtime event column " + expected.name());
            }
        }
    }

    private void publish(ConnectorTableMetadata definition, MetaIcebergCreation creation,
                         CatalogDescriptor descriptor) {
        var name = creation.target();
        var connector = SessionContextConverter.toConnectorSession(creation.context().session(),
                name.catalog(), name.schema());
        var catalog = new CoordinatorMetaIcebergCatalogAuthority(creation.access().runtime(),
                descriptor, Optional.of(creation));
        var actor = new org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor(
                creation.binding().subject().tenant(), creation.binding().subject().principal());
        if (catalog.table(actor, name.schema(), name.table()).present()) {
            throw new org.pangrova.common.exception.PangrovaException(
                    org.pangrova.common.enums.PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Iceberg CREATE rejected: CONFLICT");
        }
        var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(), secrets,
                ignored -> Optional.empty(), ignored -> Optional.empty(), pluginDirectory,
                ignored -> Optional.empty(), ignored -> Optional.empty(), ignored -> Optional.empty(),
                ignored -> Optional.of(catalog));
        try (AutoCloseable releaseFactory = factory::shutdown) {
            var handle = (ConnectorCatalogHandle) factory.create(descriptor);
            try (AutoCloseable releaseHandle = handle::shutdown) {
                creation.access().requireLive();
                handle.getMetadata(connector).createTable(connector, definition);
            }
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to release Iceberg CREATE resources", failure);
        }
    }
}
