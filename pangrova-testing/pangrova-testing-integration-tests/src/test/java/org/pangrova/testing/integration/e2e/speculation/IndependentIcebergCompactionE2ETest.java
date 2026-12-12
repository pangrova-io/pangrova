package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.testing.testkit.E2ETest;

import static org.assertj.core.api.Assertions.assertThat;

@E2ETest
@Tag("native-runtime-owner")
class IndependentIcebergCompactionE2ETest {
    @Test
    void ordinaryJdbcCompactRewritesFiveFilesAndPreservesTheHistoricalSnapshot() throws Exception {
        String table = "spec_catalog.default.compact_fixture";
        var flight = ResultProtocol.GRPC_TLS;
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                processes.command("CREATE TABLE " + table + " (id BIGINT)", flight);
                // Each independent commit contributes one file to the official BinPack planner's group.
                for (long id = 1; id <= 5; id++) {
                    processes.command("INSERT INTO " + table + " VALUES (" + id + ")", flight);
                }
                long before = IndependentMaterializedDatasetE2ETest.snapshot(processes, table);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var receipt = sql.executeQuery("COMPACT " + table)) {
                        assertThat(receipt.next()).isTrue();
                        assertThat(receipt.getLong("files_compacted")).isEqualTo(5);
                        assertThat(receipt.getLong("files_produced")).isEqualTo(1);
                        assertThat(receipt.next()).isFalse();
                    }
                    long after = IndependentMaterializedDatasetE2ETest.snapshot(processes, table);
                    assertThat(after).isNotEqualTo(before);
                    for (long version : new long[]{before, after}) {
                        try (var rows = sql.executeQuery("SELECT id FROM " + table + " FOR VERSION AS OF "
                                + version + " ORDER BY id")) {
                            for (long id = 1; id <= 5; id++) {
                                assertThat(rows.next()).isTrue();
                                assertThat(rows.getLong(1)).isEqualTo(id);
                            }
                            assertThat(rows.next()).isFalse();
                        }
                    }
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Compaction diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }
}
