package org.pangrova.coordinator.query.execution.dispatch;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;
import org.pangrova.query.dispatch.StatementResult;

import org.pangrova.execution.task.DispatchResult;

import org.pangrova.query.api.enums.QueryState;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.parser.api.ast.expression.ArrayConstructor;
import org.pangrova.parser.api.ast.expression.FunctionCall;
import org.pangrova.parser.api.ast.statement.dml.InsertOverwriteStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.query.dispatch.StatementExecutionContext;

/** Verifies that literal DML is admitted and dispatched without a Coordinator row writer. */
class PlanExecutionFactoryInsertTest {

    private static final Identifier TABLE = Identifier.of("test", "analytics", "events");
    private static final SchemaTableName SCHEMA_TABLE = new SchemaTableName("analytics", "events");

    @Test
    void insertValuesDispatchesWithoutAllocatingBeforeProtectedCompilation() {
        Fixture fixture = new Fixture();
        List<List<Expression>> rows = List.of(
                List.of(Literal.ofInteger(1), Literal.ofDecimal(new BigDecimal("1.25")),
                        Literal.ofTimestamp("2026-09-19 08:30:00"),
                        new ArrayConstructor(List.of(Literal.ofDecimal(new BigDecimal("0.5")),
                                Literal.ofDecimal(new BigDecimal("1.5")))),
                        new FunctionCall(Identifier.of("FILE_FROM_URL"),
                                List.of(Literal.ofString("https://example.invalid/a.pdf")),
                                false, Optional.empty())),
                List.of(Literal.ofInteger(2), Literal.ofNull(), Literal.ofNull(),
                        new ArrayConstructor(List.of(Literal.ofDecimal(new BigDecimal("2.5")),
                                Literal.ofDecimal(new BigDecimal("3.5")))), Literal.ofNull()));
        InsertStatement statement = new InsertStatement(TABLE,
                Optional.of(List.of("id", "amount", "created_at", "embedding", "asset")), rows);

        StatementResult result = fixture.execute(statement);

        assertThat(fixture.dispatched).containsExactly(statement);
        assertThat(fixture.metadata.beginInsertCount).isZero();
        assertThat(fixture.metadata.beginOverwriteCount).isZero();
        assertThat(fixture.tracker.hasWriteContext("insert-query")).isFalse();
        assertThat(fixture.events).containsExactly("dispatch", "callback");
        assertThat(result.mutatedTable()).isEqualTo("test.analytics.events");
    }

    @Test
    void literalInsertsReadTheTargetMetadataOnceWithEitherColumnLayout() {
        var explicit = new Fixture();
        explicit.execute(new InsertStatement(TABLE, Optional.of(List.of("id")),
                List.of(List.of(Literal.ofInteger(7)))));
        var implicit = new Fixture();
        implicit.execute(new InsertStatement(TABLE, Optional.empty(),
                List.of(List.of(Literal.ofInteger(7), Literal.ofNull(), Literal.ofNull(),
                        Literal.ofNull(), Literal.ofNull()))));

        assertThat(List.of(
                List.of(explicit.metadata.tableHandleReads, explicit.metadata.tableMetadataReads),
                List.of(implicit.metadata.tableHandleReads, implicit.metadata.tableMetadataReads)))
                .as("table handle and metadata reads with explicit and implicit column order")
                .containsExactly(List.of(1, 1), List.of(1, 1));
    }

    @Test
    void staticOverwriteUsesPartitionScopedContextAndSameNativeStatement() {
        Fixture fixture = new Fixture();
        InsertOverwriteStatement statement = new InsertOverwriteStatement(
                TABLE, Optional.of(List.of("id")),
                Optional.of(Map.of("region", Literal.ofString("cn"),
                        "day", Literal.ofDate("2026-09-19"))),
                List.of(List.of(Literal.ofInteger(7))));

        fixture.execute(statement);

        assertThat(fixture.dispatched).containsExactly(statement);
        assertThat(fixture.metadata.staticPartition).isEmpty();
        assertThat(statement.partitionSpec()).contains(Map.of("day", Literal.ofDate("2026-09-19"),
                "region", Literal.ofString("cn")));
        assertThat(fixture.tracker.hasWriteContext("insert-query")).isFalse();
        assertThat(fixture.events).containsExactly("dispatch", "callback");
    }

    @Test
    void insertOnlyMergeUsesAppendContextMatchingTheNativeWriteMode() {
        Fixture fixture = new Fixture();
        MergeStatement statement = new MergeStatement(TABLE, Optional.empty(),
                new TableRef(Identifier.of("test", "analytics", "source")),
                Literal.ofBoolean(true),
                List.of(new MergeStatement.MergeClause.WhenNotMatchedInsert(
                        Optional.empty(), Optional.of(List.of("id")),
                        List.of(Literal.ofInteger(7)))));

        fixture.execute(statement);

        assertThat(fixture.metadata.beginInsertCount).isZero();
        assertThat(fixture.metadata.beginOverwriteCount).isZero();
        assertThat(fixture.dispatched).containsExactly(statement);
        assertThat(fixture.tracker.hasWriteContext("insert-query")).isFalse();
    }

    @Test
    void ordinaryComputedWritesDoNotClaimManagedFileOwnership() {
        var parser = new AntlrSqlParser();
        for (String sql : List.of(
                "INSERT INTO test.analytics.events (asset) SELECT asset FROM test.analytics.source",
                "UPDATE test.analytics.events SET asset = asset",
                "MERGE INTO test.analytics.events t USING test.analytics.source s ON t.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET asset = s.asset",
                "MERGE INTO test.analytics.events t USING test.analytics.source s ON t.id = s.id "
                        + "WHEN NOT MATCHED THEN INSERT (asset) VALUES (s.asset)")) {
            var fixture = new Fixture();
            fixture.metadata.properties = Map.of("pangrova.file.storage.asset", "MANAGED");
            var statement = parser.parse(sql);
            assertThatThrownBy(() -> fixture.execute(statement))
                    .isInstanceOf(org.pangrova.common.exception.ValidationException.class)
                    .hasMessageContaining("FILE MANAGED column 'asset'");
            assertThat(fixture.dispatched).isEmpty();
            assertThat(fixture.events).isEmpty();
        }
    }

    @Test
    void ordinaryDmlCanLeaveManagedColumnsUntouchedOrSetLiteralNull() {
        var parser = new AntlrSqlParser();
        for (String sql : List.of(
                "INSERT INTO test.analytics.events (id) SELECT id FROM test.analytics.source",
                "UPDATE test.analytics.events SET asset = NULL",
                "UPDATE test.analytics.events SET id = id",
                "MERGE INTO test.analytics.events t USING test.analytics.source s ON t.id = s.id "
                        + "WHEN NOT MATCHED THEN INSERT (asset) VALUES (NULL)")) {
            var fixture = new Fixture();
            fixture.metadata.properties = Map.of("pangrova.file.storage.asset", "MANAGED");
            var statement = parser.parse(sql);
            fixture.execute(statement);
            assertThat(fixture.dispatched).containsExactly(statement);
        }
    }

    @Test
    void emptyValuesFailsBeforeWriteRegistrationOrDispatch() {
        Fixture fixture = new Fixture();
        InsertStatement empty = new InsertStatement(TABLE, Optional.empty(), List.of());

        assertThatThrownBy(() -> fixture.execute(empty))
                .hasMessageContaining("requires at least one row");
        assertThat(fixture.dispatched).isEmpty();
        assertThat(fixture.events).isEmpty();
        assertThat(fixture.tracker.hasWriteContext("insert-query")).isFalse();
    }

    @Test
    void postCommitCallbackFailureDoesNotTurnCommittedWriteIntoRetryableFailure() {
        Fixture fixture = new Fixture();
        fixture.callback = ignored -> { throw new IllegalStateException("maintenance unavailable"); };
        InsertStatement statement = new InsertStatement(
                TABLE, Optional.of(List.of("id")),
                List.of(List.of(Literal.ofInteger(1))));

        StatementResult result = fixture.execute(statement);

        assertThat(result.mutatedTable()).isEqualTo("test.analytics.events");
        assertThat(fixture.dispatched).containsExactly(statement);
    }

    @Test
    void nativeInsertCompletionCannotFinishBeforeControlPlaneAcknowledgement() {
        Fixture fixture = new Fixture();
        fixture.execute(new InsertStatement(TABLE, Optional.of(List.of("id")),
                List.of(List.of(Literal.ofInteger(1)))));

        assertThat(fixture.stateMachine.signalNativeWriteCompletedForControlPlane()).isTrue();
        assertThat(fixture.stateMachine.terminalStateReady()).isNotDone();
    }

    private static final class Fixture {
        final List<String> events = new ArrayList<>();
        final List<Statement> dispatched = new ArrayList<>();
        final InsertMetadata metadata = new InsertMetadata(events);
        final NativeWriteCommitTracker tracker = new NativeWriteCommitTracker();
        final CatalogRegistry registry = new InsertCatalogRegistry(metadata);
        java.util.function.Consumer<String> callback = ignored -> events.add("callback");
        final QuerySession session = new QuerySession(
                "insert-query", Map.of(), new org.pangrova.security.api.identity.UserIdentity(
                        "insert-user", Set.of(), Map.of(), java.time.Instant.EPOCH), "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        QueryStateMachine stateMachine;

        StatementResult execute(Statement statement) {
            PlanExecutionFactory factory = new PlanExecutionFactory(new PlanExecutionFactoryContext(
                    (state, incomingSession, nativeStatement) -> {
                        dispatched.add(nativeStatement);
                        events.add("dispatch");
                        return java.util.concurrent.CompletableFuture.completedFuture(new DispatchResult("worker.invalid", "task-1",
                                new ResultEndpoint("worker.invalid", 1, "ticket", "grpc")));
                    }, callback, (sql, ignored) -> sql,
                    registry, null));
            stateMachine = new QueryStateMachine();
            stateMachine.tryTransition(QueryState.PLANNING);
            return factory.execute(statement, new StatementExecutionContext(
                    stateMachine, "insert-query", session));
        }
    }

    private static final class InsertCatalogRegistry extends CatalogRegistry {
        private final CatalogHandle handle;

        InsertCatalogRegistry(InsertMetadata metadata) {
            super(memoryTableStores(), null);
            CatalogDescriptor descriptor = new CatalogDescriptor(
                    "test", CatalogType.CONNECTOR, "insert-test", CatalogState.ACTIVE,
                    Map.of(), "", Set.of());
            handle = new ConnectorCatalogHandle(descriptor, new InsertConnector(metadata));
        }

        @Override
        public CatalogHandle getCatalog(String name) {
            assertThat(name).isEqualTo("test");
            return handle;
        }
    }

    private record InsertConnector(InsertMetadata metadata) implements Connector {
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata; }
        @Override public ConnectorOutputHandleCodec getOutputHandleCodec() {
            return new FixtureOutputHandleCodec(
                    "pangrova.io/test/insert-output-handle", SCHEMA_TABLE,
                    Set.of("INSERT", "OVERWRITE"),
                    List.of("id", "amount", "created_at", "embedding", "asset"),
                    InsertOutput::new);
        }
        @Override public ConnectorSplitManager getSplitManager() {
            throw new AssertionError("Coordinator INSERT must not scan splits");
        }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new AssertionError("Coordinator INSERT must not read pages");
        }
        @Override public ConnectorPageSinkProvider getPageSinkProvider() {
            throw new AssertionError("Coordinator INSERT must not open page sinks");
        }
    }

    private record InsertTable() implements ConnectorTableHandle {}

    private record InsertColumn(String columnName) implements ColumnHandle {}

    private record InsertOutput(String writeMode) implements ConnectorOutputTableHandle {
        @Override public Optional<SchemaTableName> targetTable() { return Optional.of(SCHEMA_TABLE); }
    }

    private static final class InsertMetadata implements ConnectorMetadata {
        private final List<String> events;
        private final InsertTable table = new InsertTable();
        int tableHandleReads;
        int tableMetadataReads;
        int beginInsertCount;
        int beginOverwriteCount;
        Map<String, String> staticPartition = Map.of();
        Map<String, String> properties = Map.of();

        InsertMetadata(List<String> events) { this.events = events; }
        @Override public List<String> listSchemaNames(ConnectorSession session) { return List.of("analytics"); }
        @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return List.of(SCHEMA_TABLE);
        }
        @Override public void createSchema(
                ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }
        @Override public Optional<Map<String, String>> schemaProperties(
                ConnectorSession session, String schemaName) {
            if (!listSchemaNames(session).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return Optional.empty();
        }
        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            tableHandleReads++;
            return name.equals(SCHEMA_TABLE) ? table : null;
        }
        @Override public ConnectorTableMetadata getTableMetadata(
                ConnectorSession session, ConnectorTableHandle handle) {
            tableMetadataReads++;
            List<String> names = List.of("id", "amount", "created_at", "embedding", "asset");
            return new ConnectorTableMetadata(SCHEMA_TABLE, names, List.of(
                    new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                    new ConnectorTableMetadata.Column("amount", PangrovaType.DECIMAL),
                    new ConnectorTableMetadata.Column("created_at", PangrovaType.TIMESTAMP),
                    new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR),
                    new ConnectorTableMetadata.Column("asset", PangrovaType.STRUCT)), properties);
        }
        @Override public Map<String, ColumnHandle> getColumnHandles(
                ConnectorSession session, ConnectorTableHandle handle) {
            return Map.of("id", new InsertColumn("id"), "amount", new InsertColumn("amount"),
                    "created_at", new InsertColumn("created_at"),
                    "embedding", new InsertColumn("embedding"), "asset", new InsertColumn("asset"));
        }
        @Override public TableStatistics getTableStatistics(
                ConnectorSession session, ConnectorTableHandle handle) { return TableStatistics.UNKNOWN; }
        @Override public ConnectorOutputTableHandle beginInsert(
                ConnectorSession session, ConnectorTableHandle handle) {
            beginInsertCount++;
            events.add("beginInsert");
            return new InsertOutput("INSERT");
        }
        @Override public ConnectorOutputTableHandle beginOverwrite(
                ConnectorSession session, ConnectorTableHandle handle) {
            beginOverwriteCount++;
            events.add("beginOverwrite");
            return new InsertOutput("OVERWRITE");
        }
        @Override public ConnectorOutputTableHandle beginOverwrite(
                ConnectorSession session, ConnectorTableHandle handle,
                Map<String, String> partition) {
            staticPartition = Map.copyOf(partition);
            return beginOverwrite(session, handle);
        }
    }
}
