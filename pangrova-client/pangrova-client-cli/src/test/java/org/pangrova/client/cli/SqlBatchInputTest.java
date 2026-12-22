package org.pangrova.client.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlBatchInputTest {
    @TempDir Path root;

    @Test
    void bindsExactJsonScalarsAndAdmitsOnlySqlSubmissionModes() throws IOException {
        var sql = Files.writeString(root.resolve("sql"), "SELECT ?, ?, ?, ?, ?");
        var parameters = Files.writeString(root.resolve("values"),
                "[12345678901234567890, 0.01234567890123456789, \"'--?\", true, null]");
        assertThat(SqlBatchInput.read(sql, parameters))
                .isEqualTo("SELECT 12345678901234567890E+0, 0.01234567890123456789, '''--?', TRUE, NULL");
        String option = "--parameters-file";
        var args = PangrovaCli.parseArgs(new String[]{"--file", sql.toString(), option, parameters.toString(),
                "--query-job-action", "submit", "--query-job-receipt", root.resolve("job").toString()});
        var job = (PangrovaCli.QueryJobRun) args.execution;
        assertThat(((QueryJobCommand.Submit) job.command()).parameters()).isEqualTo(parameters.toAbsolutePath());
        for (String[] invalid : new String[][]{
                {option, "values"}, {"--file", "sql", option, "sql"},
                {"--file", "sql", option, "values", "--output", "values"},
                {"--file", "sql", option, "values", "--server-action", "info"}}) {
            assertThatThrownBy(() -> PangrovaCli.parseArgs(invalid)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsUnknownShapesTrailingDataAndValueLeaks() throws IOException {
        var sql = Files.writeString(root.resolve("sql"), "SELECT ?");
        for (String bad : new String[]{"[]", "[1,2]", "[{}]", "[[]]", "[1] [2]", "[\"private", "null",
                "[1e999999]", "[false,]", "[null"}) {
            var file = Files.writeString(root.resolve("values"), bad);
            assertThatThrownBy(() -> SqlBatchInput.read(sql, file)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageNotContaining("private").hasNoCause();
        }
    }
}
