package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.metastore.client.PaimonCatalogClient;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.session.SessionTableNames;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Publish only the SDK successor of an unmodified, unpublished S3 fixed primary-key declaration. */
record MetaPaimonAlterTask(MetaPaimonTables tables) implements MetadataTask<AddColumn> {
    @Override
    public StatementResult execute(AddColumn statement, StatementExecutionContext context) {
        var target = SessionTableNames.resolveTableRef(statement.tableName().parts(), context.session());
        return tables.execute(statement, context, target, selected -> {
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var deadline = selected.limit(binding);
            var previous = selected.read(SchemaPurpose.ALTER, deadline);
            var next = add(statement, previous, tables.resolved(selected), tables.pluginDirectory());
            var access = selected.access();
            var intent = new PaimonCatalogClient.AddColumn(binding.owner(), binding.acceptanceSha256(),
                    previous, statement.columnName(), next.fingerprint(), next.wire());
            var runtime = access.runtime();
            CoordinatorMetaSqlSessionAdmission.attestPaimon(context.session().sqlSessionAdmission().orElseThrow(),
                    runtime.sourceIssuerAuthority(), intent, deadline, access.workflow());
            selected.requireOriginal(context, binding);
            runtime.paimonCatalog().addColumn(intent, deadline, access.workflow());
            return StatementResult.fromRows(List.of(), target.toString(), StatementCategory.DDL);
        });
    }

    static PaimonInitialSchema add(AddColumn statement, PaimonCatalogClient.Schema previous,
            Map<String, String> resolved, Optional<Path> plugins) {
        if (previous.schemaId() != 0 || statement.defaultValue().isPresent() || statement.embeddingSpec().isPresent()
                || !statement.tableName().parts().equals(
                        List.of(previous.catalog(), previous.schema(), previous.table()))
                || !PaimonCreateDeclaration.canonicalName(statement.columnName())
                || !"BIGINT".equals(statement.columnTypeAsString())) {
            throw new IllegalArgumentException("Expected a fully qualified Paimon ADD COLUMN name BIGINT on schema 0");
        }
        return PaimonSchema.installed(plugins, format -> {
            var original = PaimonSchema.restore(format, resolved, previous);
            var next = format.addUnpublishedBigint(original.root(), original.seed(), statement.columnName());
            PaimonSchema.requireVersion(next, previous.root(), 1);
            return next;
        });
    }
}
