package org.pangrova.coordinator.query.statement;

import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.SelectItem;
import org.pangrova.parser.api.ast.SetQuery;
import org.pangrova.parser.api.ast.expression.CastExpression;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

/** Private provenance of the one empty write associated with a successful original event CREATE. */
@Internal
public final class OriginalRealtimeEventCreate implements Runnable {
    private final ConnectorQueryAuthority owner;
    private final UserIdentity actor;
    private final QualifiedTableName target;
    private final CatalogDeploymentIdentity deployment;
    private final ConnectorOutputTableHandle originalCreate;
    private final SourceTableState source;
    private final InsertSelectStatement emptyWrite;
    private final Runnable initialize;

    OriginalRealtimeEventCreate(QuerySession ownerSession, DdlExecutor.CreatedTable created,
            SourceTableState source, CreateTableStatement statement, Runnable initialize) {
        this.owner = ownerSession.queryAuthority().orElseThrow();
        this.actor = Objects.requireNonNull(ownerSession.userIdentity(), "Original event CREATE requires its actor");
        this.target = created.table();
        this.deployment = created.deployment();
        this.originalCreate = created.output();
        this.source = source;
        this.emptyWrite = emptyEventInsert(statement);
        this.initialize = initialize;
    }

    /** The trusted entry has no other relational statement parameter. */
    public InsertSelectStatement emptyWrite() {
        return emptyWrite;
    }

    /** Resolves the unopened target declaration without selecting any event data for the empty write. */
    public org.pangrova.connector.api.metadata.OriginalInputDefinitionScope inputDefinition(QuerySession session) {
        requireOwner(session);
        return new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                owner.queryId(), source.key().tenant(), target);
    }

    /** Binds the compiled empty write to the same active statement owner and principal. */
    public void requireOwner(QuerySession session) {
        if (owner.isClosed() || session.queryAuthority().orElse(null) != owner
                || !owner.queryId().equals(session.queryId()) || !actor.equals(session.userIdentity())
                || !source.key().tenant().equals(session.tenantId()) || session.internalMaterializationExecution()
                || session.stageImportWrite().isPresent()) {
            throw new IllegalStateException("Realtime empty write requires the original admitted CREATE owner");
        }
    }

    /** Requires the exact original deployment and native INSERT target before allocation. */
    public void requireTarget(QuerySession session, QualifiedTableName compiledTarget, String operation,
            List<String> partitions, CatalogDeploymentIdentity actualDeployment) {
        requireOwner(session);
        if (!target.equals(compiledTarget) || !"INSERT".equals(operation)
                || !partitions.isEmpty() || !deployment.equals(actualDeployment)) {
            throw new IllegalStateException("Realtime empty write differs from its original CREATE target");
        }
    }

    /** Rejects a catalog deployment change during the original allocation. */
    public void requireLiveDeployment(org.pangrova.table.api.identity.CatalogDeploymentIdentity actual) {
        if (!deployment.incarnationId().equals(actual.incarnationId()) || deployment.revision() != actual.revision()) {
            throw new IllegalStateException("Realtime empty write catalog deployment changed during allocation");
        }
    }

    /** Invokes only the original connector initial-write allocator with its returned CREATE output. */
    public ConnectorOutputTableHandle beginInsert(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table) {
        if (owner.isClosed() || session.getQueryAuthority().orElse(null) != owner
                || !(metadata instanceof RealtimeCdcTableInitialization realtime)) {
            throw new IllegalStateException("Realtime empty write requires its original connector authority");
        }
        return realtime.beginOriginalRealtimeEventInsert(session, table, originalCreate);
    }

    /** Checks the actual allocator result, not the name resolved by the compiler. */
    public void requireAllocation(ConnectorSession session, ConnectorOutputTableHandle allocated) {
        var physical = allocated.nativeWriteAllocation().orElseThrow();
        var actual = allocated.nativeDatasetFileSource().orElseThrow();
        if (owner.isClosed() || session.getQueryAuthority().orElse(null) != owner
                || allocated.nativeDatasetSchemaProfile() != NativeDatasetSchemaProfile.REALTIME_EVENT
                || !"INSERT".equals(allocated.writeMode()) || allocated.nativeDatasetFileLimits().isEmpty()
                || physical.operation() != NativeWriteOperation.CREATE || physical.readVersion() != 0
                || !RealtimeCdcEventSchema.names().equals(physical.writeColumnNames())
                || !source.datasetUri().equals(physical.datasetUri())
                || !MessageDigest.isEqual(source.schemaSha256(), physical.schemaFenceSha256())
                || !sameSource(actual)) {
            throw new IllegalStateException("Realtime empty write allocation differs from its original definition");
        }
    }

    /** Captures the original live CREATE identity in the existing immutable v1 write receipt. */
    public org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite retainedWriteEvidence() {
        return new org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite(
                owner.queryId(), actor.principal(), source.key().tenant(), source.tableId(), source.datasetUri(),
                deployment.incarnationId(), deployment.revision(), source.generation(), source.revision(),
                source.version(), java.util.HexFormat.of().formatHex(source.schemaSha256()),
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(source.payload()));
    }

    private boolean sameSource(SourceTableState actual) {
        return source.key().equals(actual.key()) && source.tableId().equals(actual.tableId())
                && source.datasetUri().equals(actual.datasetUri()) && source.generation() == actual.generation()
                && source.revision() == actual.revision() && source.version() == actual.version()
                && source.rows() == actual.rows() && MessageDigest.isEqual(source.schemaSha256(), actual.schemaSha256())
                && MessageDigest.isEqual(source.payload(), actual.payload());
    }

    @Override public void run() {
        initialize.run();
    }

    /** Original typed empty INSERT shape, separate from authorization or admission. */
    public static InsertSelectStatement emptyEventInsert(CreateTableStatement statement) {
        List<SelectItem> columns = statement.columns().stream().map(column -> (SelectItem) new ExpressionItem(
                new CastExpression(Literal.ofNull(), column.type()), Optional.of(column.name()))).toList();
        var empty = new Query(false, columns, List.of(), List.of(), Optional.of(Literal.ofBoolean(false)),
                List.of(), Optional.empty(), Optional.empty(), List.of(), List.of(), Optional.empty(), Optional.empty(),
                Optional.empty());
        return new InsertSelectStatement(statement.tableName(), Optional.empty(), false, new SetQuery(List.of(empty)));
    }
}
