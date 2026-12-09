package org.pangrova.coordinator.query.statement.dml;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericDataUtil;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.metadata.DeleteFilter;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.planner.metadata.DdlTypeMapper;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.types.value.ColumnValue;

import java.time.LocalTime;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Uses the exact coordinator literal extraction shared by SQL defaults and DML. */
class TimeLiteralDmlTest {
    @TempDir Path warehouse;

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @Test
    void parsedTimeDefaultAndDeleteComparisonRemainNeutralTimeValues() {
        var parser = new AntlrSqlParser();
        var add = (AlterTableStatement.AddColumn) parser.parse(
                "ALTER TABLE events ADD COLUMN event_time TIME DEFAULT TIME '23:59:59.123456'");
        var literal = add.defaultValue().orElseThrow();
        var time = LocalTime.of(23, 59, 59, 123_456_000);
        assertThat(DmlExpressionEvaluator.convertLiteralValue(literal)).isEqualTo(time);
        assertThat(DmlExpressionEvaluator.convertToColumnValue(literal)).isEqualTo(new ColumnValue.TimeValue(time));
        var delete = (DeleteStatement) parser.parse(
                "DELETE FROM events WHERE event_time = TIME '23:59:59.123456'");
        var filter = DeleteFilterConverter.convert(delete.where().orElseThrow());
        assertThat(filter).isEqualTo(new DeleteFilter.Equal("event_time", time));
    }
    @Test
    void parsedTimeDefaultReachesTheOfficialSelectedIcebergSchema() throws Exception {
        var parser = new AntlrSqlParser();
        var add = (AlterTableStatement.AddColumn) parser.parse(
                "ALTER TABLE events ADD COLUMN event_time TIME DEFAULT TIME '23:59:59.123456'");
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        var id = TableIdentifier.of("db", "events");
        try (var catalog = new HadoopCatalog(configuration, warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            catalog.createTable(id, new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "events"));
            metadata.addColumn(SESSION, handle, DdlTypeMapper.typedColumn(add.columnName(), add.columnType()),
                    DdlTypeMapper.columnStructuralProperties(add.columnName(), add.columnType()),
                    DmlExpressionEvaluator.convertLiteralValue(add.defaultValue().orElseThrow()));
        }
        try (var catalog = new HadoopCatalog(configuration, warehouse.toString())) {
            var field = catalog.loadTable(id).schema().findField("event_time");
            assertThat(field.type()).isEqualTo(Types.TimeType.get());
            var expected = LocalTime.of(23, 59, 59, 123_456_000);
            assertThat(GenericDataUtil.internalToGeneric(field.type(), field.initialDefault())).isEqualTo(expected);
            assertThat(GenericDataUtil.internalToGeneric(field.type(), field.writeDefault())).isEqualTo(expected);
        }
    }
}
