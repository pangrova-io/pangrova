package org.pangrova.parser.syntax;


import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.exception.ParseException;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.ast.type.FieldSpec;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.parser.format.AstPrinter;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies MAP and STRUCT complex type syntax in column definitions,
 * including nested complex types (ARRAY of MAP, STRUCT with ARRAY field).
 */
class ComplexTypeSyntaxTest {

    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void nestedQuotedFieldsSurviveSqlAndStorageDeclarationRoundTrips() {
        var original = (CreateTableStatement) parser.parse(
                "CREATE TABLE t (payload ARRAY(STRUCT(\"a, b)\"\"雪\" INT, \"NULL\" NUMERIC(8,2))))");
        var formatted = (CreateTableStatement) parser.parse(new AstPrinter().print(original));
        var type = original.columns().get(0).type();
        assertThat(formatted.columns().get(0).type()).isEqualTo(type);
        assertThat(RawSqlTypeParser.parse(type.toCanonicalString())).isEqualTo(type);
    }

    @Test
    void typeParserConsumesEveryParameterAndTheWholeDeclaration() {
        for (String invalid : List.of("DECIMAL(5,2,1)", "DECIMAL(5,)", "VARCHAR(2)tail",
                "STRUCT(a INT,)", "STRUCT(\"unterminated INT)", "MAP(INT, BIGINT)tail")) {
            assertThatThrownBy(() -> RawSqlTypeParser.parse(invalid))
                    .as(invalid).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(RawSqlTypeParser.parse("array( numeric ( 12 ) )"))
                .isEqualTo(new DataTypeSpec.ArrayType(new DataTypeSpec.DecimalType(12, 0)));
    }

    @Test
    void createTableWithMapColumn() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, metadata MAP(VARCHAR, INT))");
        assertThat(stmt).isInstanceOf(CreateTableStatement.class);
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns()).hasSize(2);
        assertThat(create.columns().get(1).name()).isEqualTo("metadata");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        DataTypeSpec.PrimitiveType.of(BaseType.INTEGER)));
    }

    @Test
    void createTableWithStructColumn() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, address STRUCT(street VARCHAR, city VARCHAR, zip INT))");
        assertThat(stmt).isInstanceOf(CreateTableStatement.class);
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns()).hasSize(2);
        assertThat(create.columns().get(1).name()).isEqualTo("address");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.StructType(List.of(
                        new FieldSpec("street", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)),
                        new FieldSpec("city", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)),
                        new FieldSpec("zip", DataTypeSpec.PrimitiveType.of(BaseType.INTEGER)))));
    }

    @Test
    void createTableWithNestedArrayOfMap() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, tags ARRAY(MAP(VARCHAR, VARCHAR)))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).name()).isEqualTo("tags");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.ArrayType(
                        new DataTypeSpec.MapType(
                                DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                                DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR))));
    }

    @Test
    void createTableWithStructContainingArray() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, profile STRUCT(name VARCHAR, scores ARRAY(DOUBLE)))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).name()).isEqualTo("profile");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.StructType(List.of(
                        new FieldSpec("name", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)),
                        new FieldSpec("scores", new DataTypeSpec.ArrayType(
                                DataTypeSpec.PrimitiveType.of(BaseType.DOUBLE))))));
    }

    @Test
    void createTableWithMapOfComplexValue() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, data MAP(VARCHAR, ARRAY(INT)))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).name()).isEqualTo("data");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        new DataTypeSpec.ArrayType(
                                DataTypeSpec.PrimitiveType.of(BaseType.INTEGER))));
    }

    @Test
    void createTableWithDeeplyNestedTypes() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, nested MAP(VARCHAR, STRUCT(items ARRAY(INT), label VARCHAR)))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).name()).isEqualTo("nested");
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        new DataTypeSpec.StructType(List.of(
                                new FieldSpec("items", new DataTypeSpec.ArrayType(
                                        DataTypeSpec.PrimitiveType.of(BaseType.INTEGER))),
                                new FieldSpec("label", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR))))));
    }

    @Test
    void alterTableAddMapColumn() {
        Statement stmt = parser.parse(
                "ALTER TABLE t ADD COLUMN props MAP(VARCHAR, VARCHAR)");
        assertThat(stmt).isInstanceOf(AlterTableStatement.AddColumn.class);
        AlterTableStatement.AddColumn add = (AlterTableStatement.AddColumn) stmt;
        assertThat(add.columnType()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)));
    }

    @Test
    void alterTableAddStructColumn() {
        Statement stmt = parser.parse(
                "ALTER TABLE t ADD COLUMN addr STRUCT(city VARCHAR, zip INT)");
        assertThat(stmt).isInstanceOf(AlterTableStatement.AddColumn.class);
        AlterTableStatement.AddColumn add = (AlterTableStatement.AddColumn) stmt;
        assertThat(add.columnType()).isEqualTo(
                new DataTypeSpec.StructType(List.of(
                        new FieldSpec("city", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)),
                        new FieldSpec("zip", DataTypeSpec.PrimitiveType.of(BaseType.INTEGER)))));
    }

    @Test
    void alterTableChangeColumnToMap() {
        Statement stmt = parser.parse(
                "ALTER TABLE t ALTER COLUMN meta TYPE MAP(VARCHAR, BIGINT)");
        assertThat(stmt).isInstanceOf(AlterTableStatement.ChangeColumnType.class);
        AlterTableStatement.ChangeColumnType change = (AlterTableStatement.ChangeColumnType) stmt;
        assertThat(change.newType()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        DataTypeSpec.PrimitiveType.of(BaseType.BIGINT)));
    }

    @Test
    void mapAsIdentifierInSelect() {
        Statement stmt = parser.parse("SELECT map FROM t");
        assertThat(stmt).isNotNull();
    }

    @Test
    void structAsIdentifierInSelect() {
        Statement stmt = parser.parse("SELECT struct FROM t");
        assertThat(stmt).isNotNull();
    }

    @Test
    void containerAndStorageDeclarationsCannotBeCastTargets() {
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS MAP(VARCHAR, INT)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to MAP(VARCHAR, INTEGER) is not supported");
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS STRUCT(name VARCHAR, age INT)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to STRUCT(\"name\" VARCHAR, \"age\" INTEGER) is not supported");
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS VECTOR(8)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to VECTOR(8) is not supported");
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS FILE) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("CAST to FILE is not supported");
    }

    @Test
    void aCastSiteKeepsTheDeclaredLengthAndItsRejectionsArePositioned() {
        var cast = castTypeOf("SELECT CAST(x AS VARCHAR(8)) FROM t");
        assertThat(cast).isEqualTo(DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR, 8));
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS VARCHAR(0)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("Invalid VARCHAR length");
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS VARCHAR(99999999999)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("Invalid VARCHAR length");
        assertThatThrownBy(() -> parser.parse("SELECT CAST(x AS DECIMAL(2, 5)) FROM t"))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("Invalid DECIMAL declaration")
                .hasMessageContaining("Scale must be between 0 and precision (2), got: 5");
    }

    private DataTypeSpec castTypeOf(String sql) {
        var query = (org.pangrova.parser.api.ast.Query) parser.parse(sql);
        var expression = ((org.pangrova.parser.api.ast.ExpressionItem) query.selectItems().get(0)).expression();
        return ((org.pangrova.parser.api.ast.expression.CastExpression) expression).targetType();
    }

    @Test
    void mapColumnCaseInsensitive() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, m map(varchar, int))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.MapType(
                        DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR),
                        DataTypeSpec.PrimitiveType.of(BaseType.INTEGER)));
    }

    @Test
    void structColumnCaseInsensitive() {
        Statement stmt = parser.parse(
                "CREATE TABLE t (id BIGINT, s struct(name varchar, age int))");
        CreateTableStatement create = (CreateTableStatement) stmt;
        assertThat(create.columns().get(1).type()).isEqualTo(
                new DataTypeSpec.StructType(List.of(
                        new FieldSpec("name", DataTypeSpec.PrimitiveType.of(BaseType.VARCHAR)),
                        new FieldSpec("age", DataTypeSpec.PrimitiveType.of(BaseType.INTEGER)))));
    }
}
