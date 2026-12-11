package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.parser.format.AstPrinter;

import static org.assertj.core.api.Assertions.assertThat;

class ExternalTableSyntaxTest {
    @Test
    void externalRegistrationUsesQualifiedExactVersion() {
        var parser = new AntlrSqlParser();
        var statement = (ExternalTableStatement.Register) parser.parse(
                "REGISTER TABLE catalog1.schema1.t1 LOCATION 's3://bucket/root' VERSION 7");
        assertThat(statement.tableName().parts()).containsExactly("catalog1", "schema1", "t1");
        assertThat(statement.location()).isEqualTo("s3://bucket/root");
        assertThat(statement.version()).isEqualTo(7L);
        var retirement = (ExternalTableStatement.Unregister) parser.parse("UNREGISTER TABLE catalog1.schema1.t1");
        assertThat(retirement.tableName()).isEqualTo(statement.tableName());
        var printer = new AstPrinter();
        assertThat(parser.parse(printer.print(statement))).isEqualTo(statement);
        assertThat(parser.parse(printer.print(retirement))).isEqualTo(retirement);
    }
}
