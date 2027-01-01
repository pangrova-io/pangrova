package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** P0-2 absent Meta owners fail closed; no second store or fabricated publication is opened for them. */
class MetaNativeCapabilityRefusalTest {
    private static final CatalogDescriptor DESCRIPTOR = new CatalogDescriptor("lake", CatalogType.CONNECTOR,
            "lance", CatalogState.ACTIVE, Map.of("warehouse", "s3://bucket/warehouse"), "", Set.of("tenant"),
            "catalog-incarnation", 1);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
    private static final byte[] SCHEMA = new byte[32];

    @Test
    void managedControlRefusesUnimplementedScanCleanupAndPreparation() throws Exception {
        var dependencies = new WorkerNativeDatasetControl.Dependencies(() -> List.of(),
                () -> { throw new AssertionError("No journal is read by a refusing control"); },
                () -> { throw new AssertionError("No fencer is read by a refusing control"); },
                () -> { throw new AssertionError("No epoch is read by a refusing control"); });
        try (var client = new NativeDatasetControlClient("test-credential")) {
            var control = new MetaNativeDatasetControl(DESCRIPTOR, dependencies, client, Optional.empty(),
                    () -> { throw new AssertionError("No Worker selected without a query authority"); });
            var session = session();
            assertThatThrownBy(() -> control.scanOrdinaryPartitions(session, KEY, snapshot(), OptionalLong.empty(), 8,
                    SplitPlanningBudget.standard())).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> control.scanPartitions(session, snapshot(), OptionalLong.empty(), 8,
                    SplitPlanningBudget.standard()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Meta native partition scans");
            assertThatThrownBy(() -> control.cleanupSourceObjects(session, reservation()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Meta source cleanup");
            assertThatThrownBy(() -> control.prepareWrite(session, null, List.of(), null, reservation()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Meta managed writes");
        }
    }

    @Test
    void paimonServingCatalogFailsClosedWithoutAnAuthorizedSessionOwner() {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/warehouse", "type", "meta"), "", Set.of("tenant"),
                "paimon-incarnation", 1);
        var eligible = new MetaNativeDatasetAuthorities.EligibleReads(ignored -> false, ignored -> false,
                ignored -> false, ignored -> false);
        var source = new MetaNativeSourceCatalog(descriptor, eligible, new MetaStageFileAuthority());
        assertThatThrownBy(source::paimonServingCatalog)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("requires the original authenticated Meta owner");
    }

    @Test
    void sourceCatalogCleanupAndStageFilePinFailClosedUntilTheMetaOwnerExists() {
        var eligible = new MetaNativeDatasetAuthorities.EligibleReads(ignored -> false, ignored -> false,
                ignored -> false, ignored -> false);
        var catalog = new MetaNativeSourceCatalog(DESCRIPTOR, eligible, new MetaStageFileAuthority());
        assertThatThrownBy(() -> catalog.reserveCleanup(reservation()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Meta source catalog reserveCleanup requires the original authenticated Meta owner");
        assertThatThrownBy(() -> catalog.completeCleanup(reservation(), null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Meta source catalog completeCleanup requires the original authenticated Meta owner");
        assertThatThrownBy(() -> new MetaStageFileAuthority().requireRetainedStageFile(null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Meta Stage FILE publication requires the original Meta published-FILE root owner");
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
        };
    }

    private static AcceptedSourceSnapshot snapshot() {
        String membership = "a".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-incarnation", 1),
                "tenant", UUID.randomUUID().toString(), 1, "s3://bucket/warehouse/events", 3,
                "_pangrova/prepared/" + membership + ".manifest", new byte[32], SCHEMA, 256, "V2",
                membership, 1);
    }

    private static SourcePublicationReservation reservation() {
        var table = new SourceTableState(KEY, UUID.randomUUID().toString(), "s3://bucket/warehouse/events", 1,
                1, 0, 0, SCHEMA, new byte[] {1});
        String fingerprint = "b".repeat(64);
        return new SourcePublicationReservation(table, "query", fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", Optional.empty());
    }
}
