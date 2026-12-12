package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.security.codec.authorization.OriginalCreateAuthorizationReceiptCodec;
import org.pangrova.table.config.TableControlSettings;

import java.util.Objects;
import java.util.Optional;

/** Coordination-owned original foreground DDL declaration and exact admitted authorization receipt. */
@Internal
public record OriginalSdkCreateStatement(ConnectorTableMetadata declaration, WriteAuthorizationReceipt receipt) {
    public static final String MODE = OriginalCreateAuthorizationReceiptCodec.MODE;

    public OriginalSdkCreateStatement {
        Objects.requireNonNull(declaration);
        Objects.requireNonNull(receipt);
    }

    /** Capture the original live CREATE statement without reconstructing a deferred DML authorization. */
    public static Optional<OriginalSdkCreateStatement> capture(CatalogDescriptor catalog,
            StatementExecutionContext context) {
        if (context == null || context.session() == null || context.stateMachine() == null) return Optional.empty();
        var state = context.stateMachine();
        var session = context.session();
        var actor = session.userIdentity();
        var owner = state.journalGrant();
        if (actor == null || session.tenantId() == null || session.tenantId().isBlank()
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()
                || session.snapshotReadFence().isPresent() || !session.sourceSnapshots().isEmpty()
                || !session.sourceIncrementalRanges().isEmpty() || !state.isOwnedBy(actor.principal())
                || !state.hasJournalOwnership() || owner == null || !context.queryId().equals(session.queryId())
                || !context.queryId().equals(owner.executionId()) || !session.tenantId().equals(state.getTenantId())
                || !state.hasConnectorAuthority() || session.queryAuthority().orElse(null) != state.connectorAuthority()
                || !TableControlSettings.fromSystemProperties().enabled()) return Optional.empty();
        String sql = state.getSql();
        if (sql == null || !(new AntlrSqlParser().parse(sql) instanceof CreateTableStatement statement)
                || statement.ifNotExists() || !statement.partitionColumns().isEmpty()
                || !statement.sortColumns().isEmpty() || !statement.primaryKeyColumns().isEmpty()
                || statement.useZOrder() || statement.columns().stream().anyMatch(column ->
                    column.defaultValue().isPresent() || column.embeddingSpec().isPresent())) {
            return Optional.empty();
        }
        var target = SessionTableNames.resolveTableRef(statement.tableName().parts(), session);
        if (!catalog.name().equals(target.catalog())) return Optional.empty();
        var definition = TableDeclarationCompiler.compile(new SchemaTableName(target.schema(), target.table()),
                statement);
        var generated = GeneratedColumnMetadataCodec.decode(definition.properties());
        if (!generated.getDefinitionsList().isEmpty()) return Optional.empty();
        var name = definition.table();
        var receipt = OriginalCreateAuthorizationReceiptCodec.encode(WriteDeclarationSnapshot.capture(
                new QualifiedTableName(catalog.name(), name.schema(), name.table()), definition,
                generated.toByteArray(), false), Sha256Digests.sha256Hex(sql));
        return Optional.of(new OriginalSdkCreateStatement(definition, receipt));
    }

}
