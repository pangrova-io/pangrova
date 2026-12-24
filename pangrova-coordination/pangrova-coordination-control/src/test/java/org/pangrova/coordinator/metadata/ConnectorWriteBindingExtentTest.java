package org.pangrova.coordinator.metadata;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorWriteBindingExtentTest {
    @Test
    void originalTypedHandleMarksOnlyTheExactPositiveEagerBase() {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket"), "", Set.of(), "incarnation", 3);
        var codec = new ConnectorOutputHandleCodec() {
            @Override public String typeUrl() { return "fixture/handle"; }
            @Override public int codecVersion() { return 1; }
            @Override public byte[] serialize(ConnectorOutputTableHandle handle) { return new byte[]{1}; }
            @Override public ConnectorOutputTableHandle deserialize(int version, byte[] payload) {
                throw new UnsupportedOperationException("This fixture verifies only original binding creation");
            }
            @Override public List<String> writeColumnNames(ConnectorOutputTableHandle handle) {
                return List.of("id");
            }
        };
        var connector = (Connector) Proxy.newProxyInstance(Connector.class.getClassLoader(),
                new Class<?>[]{Connector.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getOutputHandleCodec")) return codec;
                    throw new AssertionError(method.getName());
                });
        var catalog = new ConnectorCatalogHandle(descriptor, connector);
        var sha = Sha256Digests.sha256().digest(new byte[]{1});
        String intent = "ab".repeat(32);
        var accepted = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, "s3://bucket/db/t", 3, "_pangrova/prepared/" + intent + ".manifest",
                sha, sha, 10, "V2", intent, 3, "cd".repeat(32));
        var allocation = new NativeWriteAllocation(accepted.datasetUri(), NativeWriteOperation.APPEND, accepted.version(),
                sha, "write", "_pangrova/write-staging/write", "generation", List.of("id"));
        var original = OriginalArrowInputAllocationCodec.freeze(allocation,
                new Schema(List.of(new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), List.of()))),
                2, 8192, 16384, 2);
        var typed = ConnectorWriteBindingFactory.create(catalog, handle(accepted, allocation, original, true));
        assertThat(typed.getLance().getBaseSnapshot().getClosureProfileValue()).isEqualTo(2);
        var legacy = ConnectorWriteBindingFactory.create(catalog, handle(accepted, allocation, original, false));
        assertThat(legacy.getLance().getBaseSnapshot().getClosureProfileValue()).isZero();
        assertThat(typed.getLance().getBaseSnapshot().toBuilder().clearClosureProfile().build())
                .isEqualTo(legacy.getLance().getBaseSnapshot());
        assertThat(typed.getLance().getOriginalInputAllocation()).isEqualTo(legacy.getLance().getOriginalInputAllocation());
        assertThatThrownBy(() -> ConnectorWriteBindingFactory.create(catalog,
                handle(accepted, allocation, null, true))).isInstanceOf(IllegalArgumentException.class);
    }

    private static ConnectorOutputTableHandle handle(AcceptedSourceSnapshot accepted, NativeWriteAllocation allocation,
            NativeOriginalArrowInputAllocation original, boolean extent) {
        return new ConnectorOutputTableHandle() {
            @Override public boolean acceptedWriteBaseExtent() { return extent; }
            @Override public Optional<AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() { return Optional.of(accepted); }
            @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() { return Optional.of(allocation); }
            @Override public Optional<NativeOriginalArrowInputAllocation> nativeOriginalArrowInputAllocation() {
                return Optional.ofNullable(original);
            }
        };
    }
}
