package org.pangrova.coordinator.metadata.read;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.task.CtasTask;
import org.pangrova.parser.api.ast.statement.CreateTableAsSelectStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.types.primitive.DecimalType;

import static org.assertj.core.api.Assertions.assertThat;

class CtasDecimalDeclarationTest {
    @Test
    void queryResultsRetainPrecisionAndScaleInStorageDeclarations() {
        var schema = CalciteSchema.createRootSchema(false);
        var compiler = new SqlCompiler(new PangrovaPlanner(schema), new SubstraitConverter(),
                new SubstraitPlanSerializer());
        var source = (CreateTableStatement) compiler.parseToAst(
                "CREATE TABLE amounts (price DECIMAL(30,8), units DECIMAL(38,0))");
        var declaration = TableDeclarationCompiler.compile(new SchemaTableName("default", "amounts"), source);
        schema.add("amounts", new MetadataResolvedTable(declaration));
        var ctas = (CreateTableAsSelectStatement) compiler.parseToAst(
                "CREATE TABLE copied AS SELECT price, units, CAST(price AS DECIMAL(12,6)) AS quoted FROM amounts");
        var query = compiler.compileToPlannedQuery(new AstPrinter().print(ctas.query()));
        assertThat(query.queryOutputColumnTypeNames())
                .containsExactly("DECIMAL(30,8)", "DECIMAL(38,0)", "DECIMAL(12,6)");
        var columns = CtasTask.deriveColumnDefinitions(query);
        var target = new CreateTableStatement(ctas.tableName(), columns, false,
                List.of(), List.of(), List.of(), false, Optional.empty(), Map.of());
        var copied = TableDeclarationCompiler.compile(new SchemaTableName("default", "copied"), target);
        assertThat(copied.typedColumns()).extracting(column -> column.parameterizedType())
                .containsExactly(new DecimalType(30, 8), new DecimalType(38, 0), new DecimalType(12, 6));
    }
}
