package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStagePreparation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.function.catalog.FunctionContractHashes;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.FrozenStageWriteProjection;
import org.pangrova.testing.integration.e2e.CanonicalWorkerInventory;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.util.List;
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
        var registry = new JdbcWorkerRegistry(db);
        var actual = CanonicalWorkerInventory.actual();
        var process = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var selection = Optional.of(new FrozenStagePreparation(FrozenStageWriteProjection.getDefaultInstance(),
                "stage-writer", process, Sha256Digests.sha256Hex(actual.toByteArray())));
        try (var connection = db.getConnection()) {
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, Optional.empty());
            assertThatThrownBy(() -> JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection))
                    .isInstanceOf(SecurityException.class);

            var original = snapshot(process, actual);
            registry.register(original);
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection);

            var changed = refreshedInventory(actual);
            assertThat(registry.refreshRegistration(snapshot(process, changed))).isTrue();
            assertThatThrownBy(() -> JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection))
                    .isInstanceOf(SecurityException.class);

            assertThat(registry.refreshRegistration(original)).isTrue();
            JdbcFrozenStagePreparation.requireRegisteredInventory(connection, selection);
            assertThat(registry.unregister(original.registrationIdentity())).isTrue();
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

    private static WorkerSnapshot snapshot(WorkerExecutionIdentity process, CapabilityInventory inventory) {
        long now = System.currentTimeMillis();
        return new WorkerSnapshot("stage-writer", "worker.test", 8080, 9090, 2, null, List.of(), "NONE",
                0, 0, 4096, now, now, 9191, null, CapabilityInventoryCodec.encode(inventory),
                9443, process.admissionDomainId(), process.incarnationId());
    }
}
