package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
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
        return tables.execute(statement, context, target, selected -> {
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var deadline = selected.limit(binding);
            var access = selected.access();
            var runtime = access.runtime();
            var catalog = selected.descriptor();
            var uuid = PaimonCreateDeclaration.tableId(access.tenant(), catalog.name(), catalog.incarnationId(),
                    context.queryId(), binding.acceptanceSha256());
            var declaration = PaimonCreateDeclaration.build(statement, uuid,
                    tables.resolved(selected), tables.pluginDirectory());
            var intent = new PaimonCatalogClient.Intent(binding.owner(), binding.acceptanceSha256(),
                    access.tenant(), selected.actor(), access.revision(), catalog.name(), catalog.incarnationId(),
                    catalog.revision(), target.schema(), target.table(), declaration.uuid(), declaration.root(),
                    declaration.storageNamespace(), selected.namespace(),
                    declaration.schema().fingerprint(), declaration.schema().wire());
            CoordinatorMetaSqlSessionAdmission.attestPaimon(context.session().sqlSessionAdmission().orElseThrow(),
                    runtime.sourceIssuerAuthority(), intent, deadline, access.workflow());
            selected.requireOriginal(context, binding);
            runtime.paimonCatalog().create(intent, deadline, access.workflow());
            return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
        });
    }
}
