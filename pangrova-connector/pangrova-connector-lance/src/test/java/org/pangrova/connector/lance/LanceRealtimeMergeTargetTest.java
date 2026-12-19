package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Connector payload round trip only. The catalog separately proves original initialization and retained stages. */
class LanceRealtimeMergeTargetTest {
    private static final String ROOT = "s3://bucket/warehouse/events.lance";
    private static final String SCOPE = Sha256Digests.sha256Hex("fixture scope");
    private static final SchemaTableName NAME = new SchemaTableName("default", "events");

    @Test
    void materializedTargetPreservesTheSourceDeclarationAndReopensThroughTheOriginalCodec() {
        var snapshot = selected(true, SCOPE);
        var target = LanceMetadata.realtimeSuccessor(snapshot, selected(true, SCOPE).reference(), 10_000);
        var source = LanceCatalogStore.decode(target.source().table());
        var reopened = LanceCatalogStore.decode(target.target());
        assertThat(source).isEqualTo(snapshot.table());
        assertThat(source.version()).isEqualTo(2L);
        assertThat(source.rowCount()).isZero();
        assertThat(reopened).isEqualTo(new LanceTableHandle(source.catalog(), source.tenantId(), source.table(),
                source.tableId(), source.datasetUri(), source.columns(), source.properties(), source.schemaFence(),
                3L, source.revision() + 1, 10_000L));
        assertThat(target.target().payload()).isNotEqualTo(target.source().table().payload());
    }

    @Test
    void refusesOrdinaryTablesInvalidExtentsChangedScopesAndCrossTenantAccess() {
        var original = selected(true, SCOPE);
        var base = original.reference();
        assertThatThrownBy(() -> LanceMetadata.realtimeSuccessor(original, base, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceMetadata.realtimeSuccessor(original, base, 10_001))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceMetadata.realtimeSuccessor(selected(false, SCOPE), base, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceMetadata.realtimeSuccessor(selected(true, Sha256Digests.sha256Hex("moved")),
                base, 1)).isInstanceOf(IllegalArgumentException.class);
        var metadata = new LanceMetadata("events", "s3://bucket/warehouse",
                () -> { throw new AssertionError("Unauthenticated source lookup"); }, Optional.empty());
        assertThatThrownBy(() -> metadata.realtimeMergeTarget(LanceSplitManagerTest.session("other"),
                new SourceTableKey("tenant", NAME), base, 1)).isInstanceOf(SecurityException.class);
    }

    private static LanceCatalogStore.Snapshot selected(boolean event, String scope) {
        var columns = RealtimeCdcEventSchema.columns().stream()
                .map(column -> new LanceColumn(column.name(), column.type(),
                        PangrovaTypeConverter.toType(column.type()).getTypeSignature())).toList();
        var properties = event ? Map.of(CdcTargetKind.PROPERTY, CdcTargetKind.EVENT_TABLE.name())
                : Map.<String, String>of();
        var table = new LanceTableHandle("events", "tenant", NAME, "event-id", ROOT,
                columns, properties, new byte[32], 2L, 9L, 0L);
        String id = Sha256Digests.sha256Hex("event init");
        var reference = new AcceptedSourceSnapshot(new SourceCatalogDeployment("events", "deployment", 1),
                "tenant", table.tableId(), 1, ROOT, 2, "_pangrova/prepared/" + id + ".manifest",
                new byte[32], table.schemaFence(), 123L, "V2", id, 1L, scope);
        return new LanceCatalogStore.Snapshot(table, reference);
    }
}
