package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.runtime.classification.TagBasedSecurityPolicy;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.ColumnTag;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Bind ALTER COLUMN to the immutable field declaration and its current Meta policy. */
record MetaColumnTags(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, ColumnTagService tagEvents) {
    private static final Logger LOG = LoggerFactory.getLogger(MetaColumnTags.class);

    MetaColumnTags(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
            SecretResolver secrets) {
        this(catalogs, projection, secrets, null);
    }
    void register(MetadataExecutionFactory factory) {
        factory.registerTask(AlterTableStatement.SetColumnTag.class, (s, c) ->
                change(s, c, s.columnName(), s.tagKey(), Optional.of(s.tagValue())));
        factory.registerTask(AlterTableStatement.UnsetColumnTag.class, (s, c) ->
                change(s, c, s.columnName(), s.tagKey(), Optional.empty()));
    }

    private StatementResult change(AlterTableStatement statement, StatementExecutionContext context, String requested,
            String key, Optional<String> value) {
        var session = context.session();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var table = SessionTableNames.resolveTableRef(statement.tableName().parts(), session);
        var access = catalogs.read(session.tenantId(), binding.subject().principal());
        if (!access.canManage(ManagedDdl.ALTER, table.catalog(), table.schema())
                || !access.canAccessSchema(table.catalog(), table.schema())
                || !access.canSelectTable(table.catalog(), table.schema(), table.table())) {
            throw denied();
        }
        var catalog = access.catalog(table.catalog()).orElseThrow(MetaColumnTags::denied);
        projection.requireCurrent(session.tenantId(), List.of(catalog));
        var client = access.runtime().managedIcebergCatalogAuthority();
        var target = new IcebergInputReader.Target(session.tenantId(), binding.subject().principal(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var selected = client.inputs().read(target, Optional.empty(), Optional.empty(), Optional.empty(),
                access.deadline(), access.workflow());
        if (!(selected instanceof IcebergInputReader.Input input)) throw denied();
        var field = field(input.columns(), requested);
        var declaration = new MetaIcebergPlanningRead(projection, secrets).declaration(table, catalog, access, input)
                .selection().declaration().requireExactDeclaration();
        var column = declaration.typedColumns().stream().filter(c -> c.name().equals(field.name())).findFirst()
                .orElseThrow(MetaColumnTags::denied);
        if (column.fieldId().orElseThrow(MetaColumnTags::denied) != field.id()) throw denied();
        if (key.equals("pii_type") && value.isPresent() && (column.type() != PangrovaType.VARCHAR
                || TagBasedSecurityPolicy.piiTypeToMaskExpression(value.orElseThrow()) == null)) {
            throw denied();
        }
        var action = new ColumnTag(table.schema(), table.table(), input.uuid(), input.snapshot().headRevision(),
                input.table().metadataLocation(), access.revision(), input.tagRevision(), field.id(), field.name(),
                key, value);
        var intent = client.intent(access.tenant(), binding.subject().principal(), catalog.name(),
                catalog.incarnationId(), catalog.revision(), action);
        projection.requireCurrent(session.tenantId(), List.of(catalog));
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) throw denied();
        access.requireLive();
        var result = client.mutate(intent, access.deadline(), access.workflow());
        if (result instanceof ManagedIcebergCatalogAuthorityClient.Denied) throw denied();
        if (result instanceof ManagedIcebergCatalogAuthorityClient.Conflict) {
            throw new CatalogBackendException("Column tag target or policy changed");
        }
        if (!(result instanceof ManagedIcebergCatalogAuthorityClient.Committed)) {
            throw new CatalogBackendException("Column tag publication is unconfirmed");
        }
        publishEvent(input, catalog, table, field, key, value);
        return new StatementResult(List.of(), List.of(), null, StatementCategory.DDL);
    }

    private void publishEvent(IcebergInputReader.Input input, org.pangrova.metadata.api.catalog.CatalogDescriptor catalog,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table, IcebergInputReader.Column field, String key,
            Optional<String> value) {
        if (tagEvents == null) return;
        String oldValue = field.tags().get(key);
        try {
            if (key.equals("sensitivity_level")) {
                String sensitive = effectiveSensitivity(input, field, value);
                tagEvents.publishTableTag(input.uuid(), catalog.name(), table.schema(), table.table(),
                        key, oldValue, sensitive);
            } else if (value.isPresent()) {
                tagEvents.assignTag(input.uuid(), catalog.name(), table.schema(), table.table(), field.name(),
                        key, oldValue, value.get());
            } else {
                tagEvents.removeTag(input.uuid(), catalog.name(), table.schema(), table.table(), field.name(),
                        key, oldValue == null ? "" : oldValue);
            }
        } catch (RuntimeException failure) {
            LOG.warn("event=column_tag_event_failed tableId={} column={} tagKey={} error={}",
                    input.uuid(), field.name(), key, failure.getMessage());
        }
    }

    private static String effectiveSensitivity(IcebergInputReader.Input input, IcebergInputReader.Column changed,
            Optional<String> value) {
        for (var column : input.columns()) {
            String level = column.id() == changed.id() ? value.orElse(null) : column.tags().get("sensitivity_level");
            if ("CONFIDENTIAL".equals(level) || "RESTRICTED".equals(level)) return "RESTRICTED";
        }
        return value.orElse(null);
    }

    static IcebergInputReader.Column field(List<IcebergInputReader.Column> columns, String requested) {
        var matches = columns.stream().filter(c -> c.name().equalsIgnoreCase(requested)).toList();
        if (matches.size() != 1 || !matches.get(0).readable()) throw denied();
        return matches.get(0);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Column tag requires an authorized, current field declaration");
    }
}
