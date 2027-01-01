package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;

import java.util.List;

/** Registers the initial native Paimon schema under the original, admitted SQL execution. */
record MetaPaimonCreateTask(MetaPaimonTables tables) implements MetadataTask<CreateTableStatement> {
    @Override
    public StatementResult execute(CreateTableStatement statement, StatementExecutionContext context) {
        var target = StatementTableTargets.resolve(statement, context.session());
        return tables.execute(statement, context, target, selected -> publish(statement, context, target, selected, null));
    }

    StatementResult executePrivate(CreateTableStatement statement, StatementExecutionContext context,
            MetaPaimonPrivateCreation.Original original, CatalogDescriptor descriptor) {
        var target = StatementTableTargets.resolve(statement, context.session());
        original.require(context);
        MetaTableLifecycle.requireForeground(context, target);
        CoordinatorMetaSqlSessionAdmission.requireOriginal(statement, context);
        if (!PaimonCreateDeclaration.foregroundCreate(context.session())
                || !org.pangrova.table.config.TableControlSettings.fromSystemProperties().enabled()) {
            throw new SecurityException("Private enrollment requires the original table runtime");
        }
        try (var operation = context.stateMachine().connectorAuthority().enterOperation()) {
            var access = tables.authority().read(context.session().userIdentity());
            if (!access.tenant().equals(context.session().tenantId())
                    || !access.principal().equals(context.session().userIdentity().principal())) {
                throw new SecurityException("Private Paimon enrollment actor changed");
            }
            var namespace = tables.projection().requirePrivatePaimonNamespace(access.tenant(), descriptor);
            var selected = new MetaPaimonTables.Selection(access, access.principal(), target, descriptor,
                    tables.projection(), namespace);
            return publish(statement, context, target, selected, original);
        }
    }

    private StatementResult publish(CreateTableStatement statement, StatementExecutionContext context,
            QualifiedTableName target, MetaPaimonTables.Selection selected, MetaPaimonPrivateCreation.Original original) {
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var deadline = selected.limit(binding);
        var access = selected.access();
        var runtime = access.runtime();
        var catalog = selected.descriptor();
        var uuid = PaimonCreateDeclaration.tableId(access.tenant(), catalog.name(), catalog.incarnationId(),
                context.queryId(), binding.acceptanceSha256());
        var declaration = PaimonCreateDeclaration.build(statement, uuid,
                original == null ? tables.resolved(selected) : catalog.providerProperties(), tables.pluginDirectory());
        var intent = new PaimonCatalogClient.Intent(binding.owner(), binding.acceptanceSha256(),
                access.tenant(), selected.actor(), access.revision(), catalog.name(), catalog.incarnationId(),
                catalog.revision(), target.schema(), target.table(), declaration.uuid(), declaration.root(),
                declaration.storageNamespace(), selected.namespace(),
                declaration.schema().fingerprint(), declaration.schema().wire());
        CoordinatorMetaSqlSessionAdmission.attestPaimon(context.session().sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, access.workflow());
        selected.requireOriginal(context, binding);
        if (original != null) original.require(context);
        runtime.paimonCatalog().create(intent, deadline, access.workflow());
        return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
    }
}
