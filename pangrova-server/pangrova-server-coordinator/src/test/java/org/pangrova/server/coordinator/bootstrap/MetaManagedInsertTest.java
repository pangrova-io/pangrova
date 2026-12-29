package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.IcebergInputReader.Column;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.metastore.client.IcebergInputReader.Snapshot;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class MetaManagedInsertTest {
    @Test
    void approvalUsesTheFreshObservationWithoutReselectingARecreatedTableOrChangedInput() {
        var uuid = UUID.randomUUID();
        var end = Instant.parse("2026-01-01T00:00:00Z");
        var first = observation(uuid, 5, "v1", false, end);
        var fresh = observation(uuid, 5, "v1", false, end.plusSeconds(4));
        assertSame(fresh, MetaManagedInsert.sameInput(first, fresh));
        for (var changed : List.of(observation(UUID.randomUUID(), 5, "v1", false, end),
                observation(uuid, 6, "v1", false, end), observation(uuid, 5, "v2", false, end),
                observation(uuid, 5, "v1", true, end))) {
            assertThrows(SecurityException.class, () -> MetaManagedInsert.sameInput(first, changed));
        }
    }

    private static Input observation(UUID uuid, long snapshot, String version, boolean filter, Instant end) {
        String root = "s3://lake/sales/orders";
        var table = new Table("sales", "orders", uuid.toString(), root, root + "/metadata/v1.json", null, 2, 1);
        var metadata = new ExactObjectRevision(StorageType.S3, "12".repeat(32), "sales/orders/metadata/v1.json",
                version, 1024);
        return new Input(uuid, table, new Snapshot(1, snapshot, "13".repeat(32)), metadata, "14".repeat(32),
                Optional.empty(), Optional.of("15".repeat(32)), List.of(), filter ? Optional.of("id > 3")
                        : Optional.empty(), List.of(new Column(1, "id", true, Optional.empty(), java.util.Map.of())), 0, end);
    }
}
