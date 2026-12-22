package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

/** Cross-checks the packaged CLI against PostgreSQL publication evidence and the Iceberg SDK. */
final class ProcessMaterializationOracle {
    private static final Logger LOG = LoggerFactory.getLogger(ProcessMaterializationOracle.class);

    private ProcessMaterializationOracle() {}

    static UUID assertPublished(IndependentLocalProcesses processes, String name,
            String kind, UUID base, Long... expected) throws Exception {
        var read = processes.query("SELECT id FROM " + name + " ORDER BY id", GRPC_TLS);
        assertThat(read.output().lines().filter(line -> line.startsWith("|")).skip(1)
                .map(line -> Long.valueOf(line.split("\\|")[1].trim())).toList()).containsExactly(expected);

        try (var connection = processes.metadataDataSource().getConnection();
                var head = connection.prepareStatement("""
                        SELECT g.generation_id, g.refresh_kind, g.base_generation_id, g.physical_schema,
                               g.physical_table, g.producing_attempt_id, e.manifest_hash
                        FROM materialization.objects o
                        JOIN materialization.generations g ON g.generation_id = o.published_generation_id
                        JOIN materialization.attempts a ON a.attempt_id = g.producing_attempt_id
                        JOIN materialization.commit_evidence e ON e.attempt_id = a.attempt_id
                        WHERE o.tenant_id = ? AND o.object_name = ? AND g.state = 'PUBLISHED'
                          AND a.state = 'PUBLISHED' AND g.physical_catalog = 'spec_catalog'
                        """)) {
            head.setString(1, ProcessSecurityAuthority.TENANT);
            head.setString(2, name);
            try (var result = head.executeQuery();
                    var iceberg = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                assertThat(result.next()).isTrue();
                UUID generation = result.getObject(1, UUID.class);
                assertThat(result.getString(2)).isEqualTo(kind);
                assertThat(result.getObject(3, UUID.class)).isEqualTo(base);
                var table = iceberg.loadTable(TableIdentifier.of(result.getString(4), result.getString(5)));
                var snapshot = table.currentSnapshot();
                try (var input = table.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    assertThat(result.getString(7)).isEqualTo(HexFormat.of().formatHex(
                            MessageDigest.getInstance("SHA-256").digest(input.readAllBytes())));
                }
                var ids = new ArrayList<Long>();
                try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot.snapshotId()).build()) {
                    for (var row : rows) {
                        ids.add(row.get(0, Long.class));
                    }
                }
                assertThat(ids).containsExactlyInAnyOrder(expected);
                LOG.info("event=materialization_verified queryId={} generation={} attempt={} snapshot={} manifest={}",
                        read.queryId(), generation, result.getObject(6), snapshot.snapshotId(), result.getString(7));
                assertThat(result.next()).isFalse();
                return generation;
            }
        }
    }
}
