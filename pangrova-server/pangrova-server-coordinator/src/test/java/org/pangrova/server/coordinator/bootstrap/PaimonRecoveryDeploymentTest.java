package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.ExternalIcebergReadDiscovery;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonRecoveryDeploymentTest {
    private static final String INCARNATION = "8507f831-7b28-4451-8437-44054cac7063";
    private static final SourceCatalogDeployment ORIGINAL = new SourceCatalogDeployment("lake", INCARNATION, 4);

    @Test
    void privateMetadataDecoratorPreservesOriginalServingDiscoveryWithoutOpeningAHandle() {
        var iceberg = descriptor("lake", "iceberg", CatalogState.ACTIVE, INCARNATION, 4);
        ExternalIcebergReadDiscovery discovery = (session, table, check) -> Optional.empty();
        var serving = new ConnectorHandleFactory() {
            @Override public CatalogHandle create(CatalogDescriptor descriptor) {
                throw new AssertionError("Discovery must precede ordinary serving lookup");
            }

            @Override
            public Optional<ExternalIcebergReadDiscovery> externalIcebergReadDiscovery(CatalogDescriptor descriptor) {
                assertThat(descriptor).isSameAs(iceberg);
                return Optional.of(discovery);
            }
        };
        var decorated = PaimonAuthoritativeCatalogFactory.withPrivateMetadata(serving, Optional.empty());
        assertThat(decorated.externalIcebergReadDiscovery(iceberg)).containsSame(discovery);
    }

    @Test
    void returnsOnlyTheExactActivePaimonDeployment() {
        var original = descriptor("lake", "paimon", CatalogState.ACTIVE, INCARNATION, 4);
        assertThat(exact(original)).contains(original);
        assertThat(exact(descriptor("lake", "paimon", CatalogState.ACTIVE, INCARNATION, 5))).isEmpty();
        assertThat(exact(descriptor("lake", "paimon", CatalogState.ACTIVE,
                "289fe39e-5e2a-4485-9a13-344ccc75c8e2", 4))).isEmpty();
        assertThat(exact(descriptor("lake", "paimon", CatalogState.SUSPENDED, INCARNATION, 4))).isEmpty();
        assertThat(exact(descriptor("lake", "iceberg", CatalogState.ACTIVE, INCARNATION, 4))).isEmpty();
        assertThat(exact(descriptor("other", "paimon", CatalogState.ACTIVE, INCARNATION, 4))).isEmpty();
        assertThat(PaimonAuthoritativeCatalogFactory.exactRecoveryDeployment(Optional.empty(), ORIGINAL)).isEmpty();
    }

    @Test
    void alreadyDecidedAbandonmentUsesOnlyExistingDurableRetirement() {
        var run = run(MaintenanceRunState.FAILED,
                "RETIRED_BEFORE_METADATA_SUBMISSION");
        assertThat(PaimonCompactionRecoveryRuntime.resumeConfirmedAbandonedRetirement(run,
                () -> CompactionVisit.RETIRED)).isTrue();
        assertThat(PaimonCompactionRecoveryRuntime.resumeConfirmedAbandonedRetirement(run,
                () -> CompactionVisit.RETRY)).isFalse();
    }

    @Test
    void unconfirmedOrOtherTerminalRunDoesNotEnterAbandonmentRetirement() {
        for (var run : List.of(run(MaintenanceRunState.RUNNING, ""),
                run(MaintenanceRunState.FAILED, "RETIRED_BEFORE_FIRST_WORKER"))) {
            assertThat(PaimonCompactionRecoveryRuntime.resumeConfirmedAbandonedRetirement(run,
                    () -> { throw new AssertionError("Not the abandoned metadata decision"); })).isFalse();
        }
    }

    private static TableMaintenanceRun run(
            MaintenanceRunState state, String disposition) {
        var start = Instant.parse("2026-01-01T00:00:00Z");
        return new TableMaintenanceRun(UUID.randomUUID(),
                UUID.randomUUID(), MaintenanceOperation.COMPACT,
                "MANUAL", state, "1", "", Map.of("compaction_recovery", disposition), "owner", start,
                state == MaintenanceRunState.RUNNING ? null : start.plusSeconds(1));
    }

    private static Optional<CatalogDescriptor> exact(CatalogDescriptor descriptor) {
        return PaimonAuthoritativeCatalogFactory.exactRecoveryDeployment(Optional.of(descriptor), ORIGINAL);
    }

    private static CatalogDescriptor descriptor(String name, String provider, CatalogState state,
            String incarnation, long revision) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, provider, state, Map.of(), "",
                Set.of(), incarnation, revision);
    }
}
