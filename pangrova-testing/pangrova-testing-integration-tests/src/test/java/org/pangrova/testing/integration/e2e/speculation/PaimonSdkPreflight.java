package org.pangrova.testing.integration.e2e.speculation;

import java.util.OptionalLong;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real original CREATE with no writer role: the schema exists but an INSERT cannot publish a native snapshot. */
final class PaimonSdkPreflight {
    private PaimonSdkPreflight() {}

    static java.nio.file.Path unqualifiedCreate(IndependentLocalProcesses processes, java.nio.file.Path reports,
            String catalogName) throws Exception {
        java.sql.SQLException refusal;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE " + catalogName + ".db.unauthorized (id BIGINT, payload BIGINT,"
                    + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                    + "'manifest.merge-min-count'='1000','bucket'='1')");
            refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.execute("INSERT INTO " + catalogName + ".db.unauthorized VALUES (1,11)"));
            assertThat(refusal.getMessage()).containsIgnoringCase("Paimon");
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "unauthorized"));
            assertThatThrownBy(() -> processes.sourceDeclaration(catalogName))
                    .isInstanceOf(java.io.IOException.class).hasMessageMatching("Exact catalog lookup failed (403|404)");
            var catalog = processes.originalPaimonInput(catalogName);
            assertThat(catalog.initial(key)).isPresent();
            assertThat(catalog.select(key, OptionalLong.empty())).isEmpty();
        }
        // Private launcher fixture only. This report is never used for production acceptance.
        return java.nio.file.Files.writeString(reports.resolve("unqualified-create.txt"), refusal.getMessage());
    }

}
