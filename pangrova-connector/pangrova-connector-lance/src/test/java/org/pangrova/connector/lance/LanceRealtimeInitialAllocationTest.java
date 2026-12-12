package org.pangrova.connector.lance;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual Lance metadata allocation only. The fixture opens neither object storage nor a Native worker. */
class LanceRealtimeInitialAllocationTest {
    @Test
    void originalRealtimePhaseUsesExistingExactRosterWithoutChangingOrdinaryS3Insert() {
        var current = new AtomicReference<SourceTableState>();
        var catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "deployment" -> new SourceCatalogDeployment("lance", "incarnation", 1);
                    case "load" -> Optional.ofNullable(current.get());
                    case "create" -> {
                        assertThat(current.compareAndSet(null, (SourceTableState) arguments[0])).isTrue();
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected metadata operation " + method.getName());
                });
        var control = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[] {NativeDatasetControlPlane.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "supportsRealtimeEventTableCreate" -> true;
                    case "schemaFingerprint" -> {
                        assertThat(arguments[2]).isSameAs(NativeDatasetSchemaProfile.REALTIME_EVENT);
                        yield new byte[32];
                    }
                    default -> throw new AssertionError("Allocation fixture does not call Native: " + method.getName());
                });
        var metadata = new LanceMetadata("lance", "s3://allocation-fixture/events",
                () -> new LanceCatalogStore(catalog), Optional.of(control));
        var session = session();
        var columns = RealtimeCdcEventSchema.columns().stream().map(column -> new ConnectorTableMetadata.Column(
                column.name(), column.type(), OptionalInt.empty(), PangrovaTypeConverter.toType(column.type()))).toList();
        var definition = new ConnectorTableMetadata(new SchemaTableName("db", "events"),
                RealtimeCdcEventSchema.names(), columns, Map.of(CdcTargetKind.PROPERTY, "EVENT_TABLE"));
        var original = (LanceOutputHandle) metadata.createTable(session, definition);

        var ordinary = metadata.beginInsert(session, original.table());
        assertThat(ordinary.nativeDatasetFileLimits()).isEmpty();
        assertThat(ordinary.nativeDatasetFileSource()).isEmpty();

        var exact = metadata.beginOriginalRealtimeEventInsert(session, original.table(), original);
        assertThat(exact.nativeDatasetFileLimits()).isEqualTo(original.nativeDatasetFileLimits()).isPresent();
        assertThat(exact.nativeDatasetSchemaProfile()).isSameAs(NativeDatasetSchemaProfile.REALTIME_EVENT);
        var write = exact.nativeWriteAllocation().orElseThrow();
        assertThat(write.operation()).isSameAs(NativeWriteOperation.CREATE);
        assertThat(write.readVersion()).isZero();
        assertThat(write.writeId()).isNotEqualTo(original.allocation().writeId());
        var source = exact.nativeDatasetFileSource().orElseThrow();
        assertThat(source.tableId()).isEqualTo(current.get().tableId());
        assertThat(source.datasetUri()).isEqualTo(current.get().datasetUri());
        assertThat(source.generation()).isOne();
        assertThat(source.revision()).isOne();
        assertThat(source.version()).isZero();
        assertThat(source.payload()).containsExactly(current.get().payload());
    }

    private static ConnectorSession session() {
        var owner = new ConnectorQueryAuthority() {
            @Override public String queryId() { return "original-create"; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() {}
            @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        };
        return new ConnectorSession() {
            @Override public String getUser() { return "owner"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lance"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
    }
}
