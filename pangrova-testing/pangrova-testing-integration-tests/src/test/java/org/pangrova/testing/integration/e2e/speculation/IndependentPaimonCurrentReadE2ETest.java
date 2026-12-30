package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import software.amazon.awssdk.core.sync.RequestBody;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/** One admitted, unfiltered S3 file: public SQL must not use mutable latest after a host restart. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonCurrentReadE2ETest extends ContainerTestBase {
    @Test
    void selectedForegroundRowsUseTheOriginalSdkVersionAfterRestart(@TempDir Path reports) throws Exception {
        String table = "lake.db.docs";
        String create = "CREATE TABLE " + table + " (id BIGINT) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000')";
        IndependentPaimonCompactionE2ETest.withFirstReadCatalog(reports, create, (processes, objects) -> {
            var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
            processes.command(create, ResultProtocol.GRPC_TLS);
            assertThat(rows(processes, table)).isEmpty();
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                    var count = sql.executeQuery("SELECT COUNT(*) FROM " + table)) {
                assertThat(count.next()).isTrue();
                assertThat(count.getLong(1)).isZero();
                assertThat(count.wasNull()).isFalse();
                assertThat(count.next()).isFalse();
            }
            // A fresh query after first publication must never reuse the previous empty observation.
            processes.command("INSERT INTO " + table + " VALUES (7), (9)", ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            var selected = catalog.select(key, OptionalLong.empty()).orElseThrow().publication();
            var originals = catalog.original(selected);
            var files = originals.members().stream()
                    .filter(member -> URI.create(member.uri()).getRawPath().endsWith(".parquet")).toList();
            assertThat(files).hasSize(1);
            var file = files.get(0);
            var uri = URI.create(file.uri());
            var object = uri.getRawPath().substring(1);
            var expected = catalog.rows(selected).stream().map(row -> row.getLong("id")).sorted().toList();
            assertThat(expected).containsExactly(7L, 9L);
            assertThat(rows(processes, table)).isEqualTo(expected);

            assertThat(file.bytes()).isBetween(1L, 1_048_576L);
            var replacement = objects.putObject(r -> r.bucket(uri.getHost()).key(object),
                    RequestBody.fromBytes(new byte[Math.toIntExact(file.bytes())]));
            assertThat(replacement.versionId()).isNotBlank().isNotEqualTo(file.version());
            long pid = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(pid);
            assertThat(catalog.select(key, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(selected);
            assertThat(catalog.original(selected)).isEqualTo(originals);
            assertThat(rows(processes, table)).isEqualTo(expected);
        });
    }

    private static List<Long> rows(IndependentLocalProcesses processes, String table) throws Exception {
        var ids = new ArrayList<Long>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var result = statement.executeQuery("SELECT id FROM " + table)) {
            while (result.next()) ids.add(result.getLong("id"));
        }
        return ids.stream().sorted().toList();
    }
}
