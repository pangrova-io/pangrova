package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.lang.reflect.Proxy;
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
    void qualifiedWriterCannotAllocateANewBatchWithoutAnOriginalMergeAuthority() {
        var control = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(),
                new Class<?>[] {NativeDatasetControlPlane.class, RealtimeCdcPublicationControl.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("realtimeEventsQualified")) return true;
                    throw new AssertionError("Unexpected Native allocation: " + method.getName());
                });
        var metadata = new LanceMetadata("events", "s3://bucket/warehouse",
                LanceRealtimeMergeTargetTest::withoutMergeAuthority, Optional.of(control));
        var session = LanceTestSessions.session("tenant");
        var original = selected(true, SCOPE);
        var target = LanceMetadata.realtimeSuccessor(original, original.reference(), 1);
        var merged = LanceCatalogStore.decode(target.target());
        var declaration = WriteDeclarationSnapshot.capture(new QualifiedTableName("events", "default", "events"),
                LanceReadSelection.declaration(merged),
                GeneratedColumnSet.newBuilder().setSchemaVersion(1).build().toByteArray(), false);
        var receipt = new WriteAuthorizationReceipt(new byte[]{1}, declaration);

        assertThat(metadata.realtimeCdcWriteQualification(session, original.table()))
                .isEqualTo(RealtimeCdcWriteQualification.READY);
        assertThat(metadata.realtimeCdcWriteQualification(session, merged))
                .isEqualTo(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET);
        assertThatThrownBy(() -> metadata.beginRealtimeCdcEvents(session, merged, receipt))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("initialized v2");
    }

    @Test
    void missingWorkersCannotHideAnUnsupportedTarget() {
        var metadata = new LanceMetadata("events", "s3://bucket/warehouse",
                LanceRealtimeMergeTargetTest::withoutMergeAuthority, Optional.empty());
        var session = LanceTestSessions.session("tenant");
        var original = selected(true, SCOPE);
        var merged = LanceCatalogStore.decode(LanceMetadata.realtimeSuccessor(
                original, original.reference(), 1).target());

        assertThat(metadata.realtimeCdcWriteQualification(session, original.table()))
                .isEqualTo(RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE);
        assertThat(metadata.realtimeCdcWriteQualification(session, merged))
                .isEqualTo(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET);
        assertThat(metadata.realtimeCdcWriteQualification(session, selected(false, SCOPE).table()))
                .isEqualTo(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET);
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
        var format = new LanceManagedDeclarationFormat();
        var declaration = declaration(original.table(), "tenant");
        assertThatThrownBy(() -> format.realtimeSuccessor("events", declaration(original.table(), "other"), base, 1))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> format.realtimeSuccessor("other", declaration, base, 1))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> format.realtimeSuccessor("events", LanceCatalogStore.state(original.table()), base, 1))
                .isInstanceOf(IllegalArgumentException.class);
        var successor = format.realtimeSuccessor("events", declaration, base, 1);
        assertThat(successor.source().table().version()).isEqualTo(2);
        assertThat(successor.target().revision()).isEqualTo(4);
        assertThat(successor.target().version()).isEqualTo(3);
        assertThat(successor.target().rows()).isEqualTo(1);
    }

    private static org.pangrova.connector.api.metadata.SourceTableState declaration(
            LanceTableHandle table, String tenant) {
        return LanceCatalogStore.state(new LanceTableHandle(table.catalog(), tenant, table.table(),
                table.tableId(), table.datasetUri(), table.columns(), table.properties(), table.schemaFence(),
                0, 1, 0));
    }

    private static LanceCatalogStore withoutMergeAuthority() {
        return new LanceCatalogStore((ManagedSourceCatalog) Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[] {ManagedSourceCatalog.class},
                (proxy, method, args) -> { throw new AssertionError("Unexpected catalog call: " + method); }));
    }

    static LanceCatalogStore.Snapshot selected(boolean event, String scope) {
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
