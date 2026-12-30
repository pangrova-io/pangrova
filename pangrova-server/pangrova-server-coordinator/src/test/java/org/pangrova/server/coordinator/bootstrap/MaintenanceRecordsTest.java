package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MaintenanceRecordsTest {
    private static final UUID TABLE = UUID.fromString("01010101-0101-0101-0101-010101010101");
    private static final UUID RUN = UUID.fromString("02020202-0202-0202-0202-020202020202");
    private static final Instant STARTED = Instant.ofEpochSecond(1_700_000_000);

    @Test
    void originalReceiptSurvivesTerminalProjectionAndMatchesServerDigest() {
        var run = new TableMaintenanceRun(RUN, TABLE, MaintenanceOperation.COMPACT, "MANUAL",
                MaintenanceRunState.RUNNING, "v1", "", Map.of("maintenance_tenant", "tenant", "lease_epoch", "7"),
                "reader", STARTED, null);
        var complete = run.finished(MaintenanceRunState.SUCCEEDED, "v2",
                Map.of("summary", "完成"), STARTED.plusSeconds(1));
        byte[] admission = MaintenanceRecords.create(run);
        byte[] finish = MaintenanceRecords.finish(new MaintenanceRunTransition(run, complete), java.util.OptionalLong.empty());
        assertEquals("5e8a266f2402a8646d328c9d7a0e3dbe1a88271cedc4bc59abbbed5d0ef57189",
                HexFormat.of().formatHex(finish, 17, 49));
        var row = ByteBuffer.allocate(admission.length + 17 + finish.length - 49)
                .put((byte) 1).put(admission, 1, admission.length - 1)
                .put(new byte[16]).put((byte) 1).put(finish, 49, finish.length - 49);
        var original = ByteString.copyFrom(row.array());
        var restored = MaintenanceRecords.run(original, RUN);
        assertEquals(run, restored.admission());
        assertEquals(complete, restored.value());
        assertEquals(Optional.empty(), restored.previous());
        assertThrows(IllegalStateException.class, () -> MaintenanceRecords.run(original, TABLE));
        assertThrows(IllegalStateException.class, () -> MaintenanceRecords.run(original.concat(original), RUN));
        row.put(admission.length + 16, (byte) 4);
        assertThrows(IllegalStateException.class,
                () -> MaintenanceRecords.run(ByteString.copyFrom(row.array()), RUN));
    }

    @Test
    void policyOperationTagsAndTableScopeSurviveAnExactRead() {
        var value = new TableMaintenancePolicy(TABLE,
                Set.of(MaintenanceOperation.COMPACT, MaintenanceOperation.REMOVE_ORPHAN_FILES),
                3, Duration.ofDays(2), Duration.ofDays(4), true, "reader", STARTED);
        var encoded = MaintenanceRecords.save(value);
        assertEquals(65, encoded[17]);
        encoded[0] = 2;
        var stored = ByteString.copyFrom(encoded);
        assertEquals(value, MaintenanceRecords.policy(stored, TABLE));
        assertThrows(IllegalStateException.class, () -> MaintenanceRecords.policy(stored, RUN));
    }
}
