package org.pangrova.coordinator.indexing.ddl;

import org.apache.paimon.catalog.Identifier;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;

import static org.assertj.core.api.Assertions.assertThat;

class IndexStatusSqlIntegrationTest {
    private static final String STATUS_SQL = "SHOW INDEXES ON cat.db.items WITH STATUS";
    private static final org.pangrova.parser.api.ast.Identifier SQL_TABLE =
            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items");
    private static final AntlrSqlParser PARSER = new AntlrSqlParser();

    @Test
    void oldSyntaxAndOptInStatusRoundTripSeparately() {
        var old = (ShowIndexesStatement) PARSER.parse("SHOW INDEXES FROM cat.db.items");
        assertThat(old).isEqualTo(new ShowIndexesStatement(SQL_TABLE));
        assertThat(old.withStatus()).isFalse();
        assertThat(new AstPrinter().print(old)).isEqualTo("SHOW INDEXES ON cat.db.items");
        var status = (ShowIndexesStatement) PARSER.parse(STATUS_SQL);
        assertThat(status.withStatus()).isTrue();
        assertThat(status.type()).isEqualTo(old.type());
        assertThat(PARSER.parse(new AstPrinter().print(status))).isEqualTo(status);
    }
}
