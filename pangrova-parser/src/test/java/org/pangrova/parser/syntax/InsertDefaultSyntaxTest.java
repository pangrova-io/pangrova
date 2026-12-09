package org.pangrova.parser.syntax;

import org.junit.jupiter.api.Test;
import org.pangrova.parser.api.ast.ExpressionItem;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.expression.DefaultValueExpression;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.enums.ExpressionType;
import org.pangrova.parser.format.AstPrinter;

import static org.assertj.core.api.Assertions.assertThat;

/** DEFAULT is a contextual INSERT value, not an identifier or a NULL literal. */
class InsertDefaultSyntaxTest {
    @Test
    void explicitDefaultHasItsOwnAstAndSurvivesPrinting() {
        var parser = new AntlrSqlParser();
        var sql = "INSERT INTO events (id, priority, note) VALUES (1, DEFAULT, 'DEFAULT'), (2, NULL, DEFAULT)";
        var insert = (InsertStatement) parser.parse(sql);
        assertThat(insert.values()).hasSize(2);
        var first = insert.values().get(0);
        var second = insert.values().get(1);
        assertThat(first.get(1)).isInstanceOf(DefaultValueExpression.class);
        assertThat(first.get(1).type()).isEqualTo(ExpressionType.DEFAULT_VALUE);
        assertThat(((Literal) first.get(2)).value()).isEqualTo(new LiteralValue.StringValue("DEFAULT"));
        assertThat(((Literal) second.get(1)).value()).isInstanceOf(LiteralValue.NullValue.class);
        assertThat(second.get(2)).isInstanceOf(DefaultValueExpression.class);
        var printed = new AstPrinter().print(insert);
        assertThat(printed).contains("DEFAULT");
        assertThat(((InsertStatement) parser.parse(printed)).values()).isEqualTo(insert.values());
    }

    @Test
    void ordinaryNonReservedDefaultColumnNameRemainsAnIdentifier() {
        var query = (Query) new AntlrSqlParser().parse("SELECT default FROM events");
        assertThat(((ExpressionItem) query.selectItems().get(0)).expression()).isInstanceOf(Identifier.class);
    }
}
