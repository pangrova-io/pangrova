package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.statement.AlterTableStatement;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.api.enums.BaseType;
import org.pangrova.parser.api.ast.expression.enums.LiteralType;
import org.pangrova.parser.format.AstPrinter;

import java.time.LocalTime;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SQL TIME expressions and schema defaults retain their declared fractional precision. */
class TimeLiteralTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @ParameterizedTest
    @CsvSource({"00:00:00,0", "12:34:56.1,1", "12:34:56.120,3", "23:59:59.123456,6"})
    void standardTimeLiteralPrintsAndParsesWithoutLosingPrecision(String text, int precision) {
        var query = (Query) parser.parse("SELECT TIME '" + text + "' AS event_time");
        var literal = (Literal) ((ExpressionItem) query.selectItems().get(0)).expression();
        assertThat(literal.literalType()).isEqualTo(LiteralType.TIME);
        var time = (LiteralValue.TimeValue) literal.value();
        assertThat(time.value()).isEqualTo(text);
        assertThat(time.parsedValue()).isEqualTo(LocalTime.parse(text));
        assertThat(time.precision()).isEqualTo(precision);
        var restored = (Query) parser.parse(new AstPrinter().print(query));
        assertThat(((Literal) ((ExpressionItem) restored.selectItems().get(0)).expression()).value())
                .isEqualTo(time);
    }

    @ParameterizedTest
    @CsvSource({"VARCHAR,VARCHAR", "VARBINARY,VARBINARY", "BIGINT,BIGINT", "INT,INTEGER",
            "INTEGER,INTEGER", "DOUBLE PRECISION,DOUBLE", "FLOAT,FLOAT", "BOOLEAN,BOOLEAN",
            "DATE,DATE", "TIME,TIME", "UUID,UUID", "TIMESTAMP,TIMESTAMP", "TIMESTAMP_NS,TIMESTAMP_NS",
            "STRING,STRING", "TINYINT,TINYINT", "SMALLINT,SMALLINT", "VARIANT,VARIANT",
            "GEOMETRY,GEOMETRY", "GEOGRAPHY,GEOGRAPHY", "BLOB,BLOB"})
    void primitiveDdlDispatchMatchesEachGrammarToken(String sqlType, BaseType base) {
        var create = (CreateTableStatement) parser.parse("CREATE TABLE events (value " + sqlType + ")");
        assertThat(create.columns().get(0).type()).isEqualTo(new DataTypeSpec.PrimitiveType(base));
    }

    @Test
    void timeRemainsIdentifierAndTypeAndDefault() {
        assertThat(parser.parse("SELECT time FROM time")).isInstanceOf(Query.class);
        assertThat(parser.parse("SELECT CAST(NULL AS TIME)")).isInstanceOf(Query.class);
        var add = (AlterTableStatement.AddColumn) parser.parse(
                "ALTER TABLE events ADD COLUMN at_time TIME DEFAULT TIME '12:34:56.123456'");
        assertThat(add.defaultValue().orElseThrow()).isEqualTo(Literal.ofTime("12:34:56.123456"));
    }
}
