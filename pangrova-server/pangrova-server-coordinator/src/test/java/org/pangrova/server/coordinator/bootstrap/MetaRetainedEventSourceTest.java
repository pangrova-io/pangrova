package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Table;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaRetainedEventSourceTest {
    private static final UUID CHECKPOINT = new UUID(3, 9);
    private static final Table TABLE = new Table("lake", "sales", "orders");
    private static final Definition FIRST = row(CHECKPOINT, 7, TABLE, "v1");

    private static Definition row(UUID checkpoint, long epoch, Table table, String version) {
        return new Definition("events", checkpoint, epoch, false, table,
                new ExactObjectRevision(StorageType.S3, "13".repeat(32), "prefix/definition", version, 512),
                "42".repeat(32), Instant.EPOCH, Instant.EPOCH, Optional.empty(), Optional.empty());
    }

    private static StreamState original(CdcTargetKind kind) {
        return StreamState.builder().streamName("events").creatorIdentity("creator").tenantId("tenant")
                .checkpointId("stream:" + CHECKPOINT).targetTable("lake.sales.orders")
                .sourceProvider("kafka").sourceFormat("json").sourceProperties(Map.of())
                .streamProperties(Map.of(CdcTargetKind.PROPERTY, kind.name()))
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).epoch(7)
                .lifecycleState(StreamLifecycleState.RUNNING).build();
    }

    @Test
    void selectsTheExactTargetAndCheckpointAndReadsOnlyOneProtectedObject() throws IOException {
        var opens = new AtomicInteger();
        var reads = new AtomicInteger();
        var result = MetaRetainedEventSource.observe(() -> {
            reads.incrementAndGet();
            return Optional.of(FIRST);
        }, row -> {
            opens.incrementAndGet();
            assertEquals(FIRST, row);
            return original(CdcTargetKind.EVENT_TABLE);
        }, (name, id, definition) -> {
            assertEquals(new QualifiedTableName("lake", "sales", "orders"), name);
            assertEquals("stream:" + CHECKPOINT, id);
            return Optional.of("committed");
        });
        assertEquals(Optional.of("committed"), result);
        assertEquals(2, reads.get());
        assertEquals(1, opens.get());
    }

    @Test
    void aRecreatedStreamOrChangedDefinitionCannotReleaseThePreviousResult() throws IOException {
        for (var next : List.of(Optional.<Definition>empty(), Optional.of(row(new UUID(3, 10), 7, TABLE, "v1")),
                Optional.of(row(CHECKPOINT, 8, TABLE, "v1")), Optional.of(row(CHECKPOINT, 7, TABLE, "v2")),
                Optional.of(row(CHECKPOINT, 7, new Table("lake", "sales", "other"), "v1")))) {
            var reads = new AtomicInteger();
            assertTrue(MetaRetainedEventSource.observe(() -> reads.getAndIncrement() == 0 ? Optional.of(FIRST) : next,
                    row -> original(CdcTargetKind.EVENT_TABLE), (name, id, definition) -> Optional.of("private")).isEmpty());
            assertEquals(2, reads.get());
        }
    }

    @Test
    void ordinaryTargetsNeverReadHistoryAndAuthorityFailureIsNotAbsence() throws IOException {
        assertTrue(MetaRetainedEventSource.observe(() -> Optional.of(FIRST),
                row -> original(CdcTargetKind.BUSINESS_ROWS), (name, id, definition) -> {
                    throw new AssertionError("Unexpected history read");
                }).isEmpty());
        var reads = new AtomicInteger();
        assertThrows(IOException.class, () -> MetaRetainedEventSource.observe(() -> {
            if (reads.getAndIncrement() != 0) throw new IOException("authorization changed");
            return Optional.of(FIRST);
        }, row -> original(CdcTargetKind.EVENT_TABLE), (name, id, definition) -> Optional.of("private")));
    }
}
