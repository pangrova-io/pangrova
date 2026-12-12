package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.SetSessionStatement;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SetSessionParserTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void decodesSqlStringLiteralExactlyOnce() {
        for (String property : List.of("schema", "'schema'", "\"schema\"")) {
            var statement = parse("SET " + property + " = 'team''s_sales'");
            assertThat(statement.propertyName()).isEqualTo("schema");
            assertThat(statement.value()).isEqualTo("team's_sales");
            assertThat(statement.stringLiteral()).isTrue();
        }
        assertThat(parse("SET 'custom''property' = ''''").propertyName()).isEqualTo("custom'property");
        assertThat(parse("SET 'custom''property' = ''''").value()).isEqualTo("'");
        assertThat(parse("SET schema = 'NULL'").value()).isEqualTo("NULL");
        assertThat(parse("SET schema = 'NULL'").stringLiteral()).isTrue();
    }

    @Test
    void keepsNonTextSyntaxDistinctFromTextWithoutChangingItsSpelling() {
        for (String literal : List.of("NULL", "TRUE", "42", "1.5", "DATE '2026-12-01'", "X'AB'")) {
            var statement = parse("SET schema = " + literal);
            assertThat(statement.stringLiteral()).as(literal).isFalse();
        }
        assertThat(parse("SET schema = NULL").value()).isEqualTo("NULL");
        assertThat(new SetSessionStatement("schema", "decoded", true).stringLiteral()).isTrue();
    }

    private SetSessionStatement parse(String sql) {
        return (SetSessionStatement) parser.parse(sql);
    }
}
