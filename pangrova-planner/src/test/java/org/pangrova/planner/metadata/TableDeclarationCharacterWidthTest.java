package org.pangrova.planner.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.parser.api.ast.statement.AlterTableStatement.AddColumn;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;

import static org.assertj.core.api.Assertions.assertThat;

class TableDeclarationCharacterWidthTest {
    @Test
    void createAndAddKeepTheSameNestedCharacterDeclarations() {
        var parser = new AntlrSqlParser();
        String type = "STRUCT(short_text CHAR(3), labels ARRAY(VARCHAR(27)), plain STRING)";
        var create = (CreateTableStatement) parser.parse("CREATE TABLE db.events (data " + type + ")");
        var add = (AddColumn) parser.parse("ALTER TABLE db.events ADD COLUMN data " + type);
        var declared = TableDeclarationCompiler.compile(new SchemaTableName("db", "events"), create)
                .typedColumns().get(0);
        var added = DdlTypeMapper.typedColumn(add.columnName(), add.columnType());

        assertThat(added).isEqualTo(declared);
        assertThat(declared.parameterizedType().getDisplayName())
                .isEqualTo("ROW(short_text VARCHAR(3),labels ARRAY(VARCHAR(27)),plain VARCHAR)");
    }
}
