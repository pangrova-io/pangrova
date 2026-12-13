package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedPartitionCursor;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceDeclaredPartitionRetentionTest {
    @Test
    void retriesTheOriginalHoldAndChecksRowEvidenceOnRetentionReopen() {
        var key = new SourceTableKey("tenant", new SchemaTableName("data", "table"));
        var owner = SnapshotPinOwner.forTrainingDataset("1".repeat(64));
        String root = "oss://bucket/warehouse";
        String uri = root + "/table";
        String membership = "2".repeat(64);
        var accepted = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "original", 1),
                "tenant", "table-uuid", 1, uri, 1, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 1, "V2", membership, 1, "3".repeat(64));
        var publication = SourceRetentionIdentity.from(accepted);
        var snapshot = new SourceSnapshot(new SourceTableState(key, "table-uuid", uri, 1, 1, 1, 0,
                new byte[32], new byte[]{1}), accepted);
        var expected = new TableIdentity("LANCE", "table-uuid", uri, publication.schemaSha256());
        var nonempty = new SourceSnapshot(new SourceTableState(key, "table-uuid", uri, 1, 1, 1, 2,
                new byte[32], new byte[]{1}), accepted);
        var current = new java.util.concurrent.atomic.AtomicReference<>(snapshot);
        var pins = new AtomicInteger();
        var catalog = ManagedSourceCatalog.class.cast(Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, args) -> {
                    if ("validateRetainedSnapshot".equals(method.getName())) {
                        assertThat(args).containsExactly(key, 1L, expected, owner);
                        return current.get();
                    }
                    assertThat(method.getName()).isEqualTo("pinRetainedSnapshot");
                    assertThat(args).containsExactly(key, publication, owner);
                    pins.incrementAndGet();
                    return current.get();
                }));
        var ready = new AtomicBoolean();
        var cursorReads = new AtomicInteger();
        var session = new ConnectorSession() {
            @Override public String getUser() { return "original-reader"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("data"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
        var control = NativeDatasetControlPlane.class.cast(Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[] {NativeDatasetControlPlane.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("openRetainedPartitionCursor");
                    assertThat(args).containsExactly(session, key, owner, accepted);
                    if (!ready.get()) return Optional.empty();
                    return Optional.of(new RetainedPartitionCursor() {
                        @Override public NativeDatasetControlPlane.RetainedReadWorker worker() {
                            throw new AssertionError("The owner must prove the page, not only report a Worker");
                        }
                        @Override public NativeDatasetScanPage page(OptionalLong after, int limit,
                                SplitPlanningBudget budget) {
                            assertThat(after).isEmpty();
                            assertThat(limit).isEqualTo(1);
                            cursorReads.incrementAndGet();
                            return new NativeDatasetScanPage(1, new byte[32], new byte[32],
                                    new byte[]{1}, 0, List.of(), OptionalLong.empty());
                        }
                    });
                }));
        var provider = new LanceRetainedSnapshotPinProvider("lake", root, session,
                () -> new LanceCatalogStore(catalog), control);

        assertThatThrownBy(() -> provider.pinDeclaredPartition("lake", "data", "table", owner, expected, publication))
                .hasMessageContaining("original Native Lance partition authority");
        assertThat(pins).hasValue(1);
        assertThat(cursorReads).hasValue(0);
        ready.set(true);
        provider.pinDeclaredPartition("lake", "data", "table", owner, expected, publication);
        assertThat(pins).hasValue(2);
        assertThat(cursorReads).hasValue(1);

        provider.validateRetainedSnapshot("lake", "data", "table", "1", owner, expected);
        current.set(nonempty);
        assertThatThrownBy(() -> provider.validateRetainedSnapshot("lake", "data", "table", "1", owner, expected))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("accepted physical rows");
        assertThat(cursorReads).hasValue(3);

        ready.set(false);
        assertThatThrownBy(() -> provider.validateRetainedSnapshot("lake", "data", "table", "1", owner, expected))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("original Native Lance partition");
        assertThat(cursorReads).hasValue(3);
    }
}
