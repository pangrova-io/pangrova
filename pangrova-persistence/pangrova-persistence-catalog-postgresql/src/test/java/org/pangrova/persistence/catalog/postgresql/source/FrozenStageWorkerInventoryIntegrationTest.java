package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStagePreparation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.function.catalog.FunctionContractHashes;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL registry and catalog checks; no Native execution or promotion is inferred. */
class FrozenStageWorkerInventoryIntegrationTest {
    @Test
    void finalAdmissionRequiresTheSameInventoryEvenAfterRefreshOfTheSameProcess() throws Exception {
        exercise(MigratedPostgres.create());
    }

    static void exercise(DataSource db) throws Exception {
        var actual = ActualNativeCatalogue.inventory();
        var process = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        String projectionSha = "01".repeat(32);
        var preparation = FrozenStagePreparation.fromPersisted("attachment", 7, projectionSha, "stage-writer",
                process.admissionDomainId(), process.incarnationId(), Sha256Digests.sha256Hex(actual.toByteArray()));
        assertThat(preparation.projection().getFileColumn()).isEqualTo("attachment");
        assertThat(preparation.projection().getRows()).isEqualTo(7);
        assertThat(preparation.projection().getPhysicalProjectionSha256().toByteArray())
                .containsExactly(java.util.HexFormat.of().parseHex(projectionSha));
        var selection = Optional.of(preparation);
        try (var connection = db.getConnection()) {
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, Optional.empty());
            assertThatThrownBy(() -> JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection))
                    .isInstanceOf(SecurityException.class);

            register(connection, process, actual);
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection);

            var changed = refreshedInventory(actual);
            replaceInventory(connection, changed);
            assertThatThrownBy(() -> JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection))
                    .isInstanceOf(SecurityException.class);

            replaceInventory(connection, actual);
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection);
            try (var delete = connection.prepareStatement("DELETE FROM worker_registry WHERE worker_id='stage-writer'")) {
                assertThat(delete.executeUpdate()).isOne();
            }
            assertThatThrownBy(() -> JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection))
                    .isInstanceOf(SecurityException.class);
        }
    }

    private static CapabilityInventory refreshedInventory(CapabilityInventory original) {
        String engine = "different-native-engine";
        var catalogue = original.getFunctionCatalog().toBuilder()
                .setImplementationBuildId("pangrova-native-" + engine).clearManifestSha256();
        catalogue.setManifestSha256(FunctionContractHashes.digest(catalogue.build()));
        return original.toBuilder().setNativeEngineVersion(engine).setFunctionCatalog(catalogue)
                .clearFunctions().addAllFunctions(original.getFunctionsList().stream()
                        .map(function -> function.toBuilder()
                                .setImplementationBuildId(catalogue.getImplementationBuildId()).build())
                        .toList()).build();
    }

    private static void register(Connection connection, WorkerExecutionIdentity process, CapabilityInventory inventory)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO worker_registry (worker_id,host,http_port,transport_port,protocol_version,
                    last_heartbeat_ms,registered_at_ms,capability_inventory_proto,copy_task_tls_port,
                    admission_domain_id,incarnation_id)
                VALUES ('stage-writer','localhost',8080,9090,2,0,0,?,9443,?,?)
                """)) {
            insert.setString(1, CapabilityInventoryCodec.encode(inventory));
            insert.setString(2, process.admissionDomainId());
            insert.setString(3, process.incarnationId());
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static void replaceInventory(Connection connection, CapabilityInventory inventory) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE worker_registry SET capability_inventory_proto=? WHERE worker_id='stage-writer'
                """)) {
            update.setString(1, CapabilityInventoryCodec.encode(inventory));
            assertThat(update.executeUpdate()).isOne();
        }
    }
}
