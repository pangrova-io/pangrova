package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LanceRealtimeCdcOutputHandleTest {
    @Test
    void originalEventAllocationRoundTripsWithoutOrdinaryNativeAppend() {
        var table = new LanceTableHandle("catalog", "tenant", new SchemaTableName("schema", "events"),
                "event-table", "file:///warehouse/events", RealtimeCdcEventSchema.columns().stream()
                .map(column -> new LanceColumn(column.name(), column.type(),
                        PangrovaTypeConverter.toType(column.type()).getTypeSignature())).toList(),
                Map.of(org.pangrova.common.enums.CdcTargetKind.PROPERTY, "EVENT_TABLE"), new byte[32], 7, 1, 0);
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 1),
                "tenant", "event-table", 1, table.datasetUri(), 7,
                "_pangrova/prepared/" + "1".repeat(64) + ".manifest", new byte[32], new byte[32], 20,
                "V2", "1".repeat(64), 1);
        var allocation = new RealtimeCdcEventAllocation(base, "official-store-incarnation",
                UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"));
        var event = new LanceRealtimeCdcOutputHandle(table, allocation, RealtimeCdcOutputHandle.MODE);
        var codec = new LanceOutputHandleCodec();
        byte[] payload = codec.serialize(event);
        var actual = (LanceRealtimeCdcOutputHandle) codec.deserialize(codec.codecVersion(), payload);
        assertThat(codec.serialize(actual)).containsExactly(payload);
        assertThat(actual.tableIdentity()).isEqualTo(table.tableIdentity());
        assertThat(actual.eventAllocation().matchesAcceptedBase(allocation.acceptedBase())).isTrue();
        assertThat(actual.eventAllocation().eventStoreIncarnation()).isEqualTo(allocation.eventStoreIncarnation());
        assertThat(actual.eventAllocation().writeId()).isEqualTo(allocation.writeId());
        assertThat(codec.writeColumnNames(actual)).containsExactlyElementsOf(RealtimeCdcEventSchema.names());
        assertThat(actual.writeBaseSnapshotId()).hasValue(7);
        assertThat(actual.nativeWriteAllocation()).isEmpty();
        assertThat(actual.nativePhysicalWriteAllocation()).isEmpty();
    }
}
