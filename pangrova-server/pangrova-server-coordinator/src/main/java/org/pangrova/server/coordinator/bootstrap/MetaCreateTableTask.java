package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.config.TableControlSettings;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

/** Dispatch by the selected deployment. Only the original statement can open a publishing SDK handle. */
record MetaCreateTableTask(CoordinatorMetaCatalogAuthority authority, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<Path> pluginDirectory, MetadataTask<CreateTableStatement> paimon)
        implements MetadataTask<CreateTableStatement> {
    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        var session = context.session();
        var target = StatementTableTargets.resolve(statement, session);
        var selected = projection.getCatalogDescriptor(target.catalog()).orElseThrow();
        if (MetaCatalogDeploymentProjection.managedPaimon(selected)) return paimon.execute(statement, context);
        if (!MetaCatalogDeploymentProjection.managedIceberg(selected)
                || !TableControlSettings.fromSystemProperties().enabled()
                || InternalNamespace.isReservedSchema(target.schema())
                || InternalNamespace.isReservedTable(target.table())
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()
                || session.snapshotReadFence().isPresent() || !session.sourceSnapshots().isEmpty()
                || !session.sourceIncrementalRanges().isEmpty()) {
            throw new SecurityException("Expected a foreground CREATE on a managed table");
        }
        return createIceberg(statement, context, target, selected);
    }

    private StatementResult createIceberg(CreateTableStatement statement, StatementExecutionContext context,
            QualifiedTableName target, CatalogDescriptor selected) {
        var state = context.stateMachine();
        var session = context.session();
        if (!state.hasJournalOwnership() || !state.hasConnectorAuthority() || session.userIdentity() == null
                || !state.isOwnedBy(session.userIdentity().principal())
                || !session.tenantId().equals(state.getTenantId())
                || session.queryAuthority().orElseThrow() != state.connectorAuthority()) {
            throw new SecurityException("Iceberg CREATE requires the original foreground owner");
        }
        try (var operation = state.connectorAuthority().enterOperation()) {
            if (state.getSql() == null || !statement.equals(new AntlrSqlParser().parse(state.getSql()))) {
                throw new SecurityException("Iceberg CREATE differs from the admitted SQL");
            }
            if (statement.ifNotExists() || statement.useZOrder() || statement.tableName().parts().size() != 3
                    || statement.columns().stream().anyMatch(column -> column.defaultValue().isPresent())) {
                throw new IllegalArgumentException("Expected an explicit Iceberg CREATE TABLE");
            }
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var access = authority.read(session.userIdentity());
            if (!session.tenantId().equals(access.tenant())
                    || !access.canManage(ManagedDdl.CREATE_TABLE, target.catalog(), target.schema())) {
                throw new AuthorizationDeniedException("Iceberg CREATE_TABLE requires the current schema grant");
            }
            var catalog = access.catalog(target.catalog()).orElseThrow();
            projection.requireCurrent(access.tenant(), List.of(catalog));
            if (!catalog.matches(selected)) throw new SecurityException("Iceberg deployment changed");
            var definition = TableDeclarationCompiler.compile(
                    new SchemaTableName(target.schema(), target.table()), statement);
            var generated = MetaGeneratedColumns.select(definition.properties(), access, binding.subject().principal());
            var creation = new MetaIcebergCreation(context, binding, target, access, generated,
                    (root, uri) -> MetaIcebergOriginals.capture(selected.properties(), secrets, access, root, uri));
            publish(definition, creation, selected);
            return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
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
