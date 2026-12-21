package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRetainedMaterializationTest {
    private static final String S3 = "s3://bucket/warehouse";
    private static final String MEMBERSHIP = "1".repeat(64);
    private static final String SCOPE = "2".repeat(64);
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("lake", "original", 1);

    @Test
    void onlyTheSelectedScopedS3PublicationDeclaresMaterialization() {
        assertThat(uses(S3, SCOPE, MEMBERSHIP, "tenant")).containsExactlyInAnyOrder(
                RetainedSnapshotUse.DIRECT_READ, RetainedSnapshotUse.MATERIALIZATION_INPUT);
        assertThat(uses(S3, "", MEMBERSHIP, "tenant")).containsExactly(RetainedSnapshotUse.DIRECT_READ);
        assertThat(uses(S3, SCOPE, "3".repeat(64), "tenant")).containsExactly(RetainedSnapshotUse.DIRECT_READ);
        assertThat(uses("oss://bucket/warehouse", SCOPE, MEMBERSHIP, "tenant"))
                .containsExactly(RetainedSnapshotUse.DIRECT_READ);
        assertThatThrownBy(() -> uses(S3, SCOPE, MEMBERSHIP, "another")).hasMessageContaining("tenant");
    }

    private Set<RetainedSnapshotUse> uses(String warehouse, String scope, String selectedMembership, String tenant) {
        var column = new LanceColumn("id", PangrovaType.INTEGER,
                PangrovaTypeConverter.toType(PangrovaType.INTEGER).getTypeSignature());
        var table = new LanceTableHandle("lake", "tenant", new SchemaTableName("schema", "table"),
                "table-id", warehouse + "/table", List.of(column), Map.of(), new byte[32], 4, 2, 2);
        var state = LanceCatalogStore.state(table);
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "deployment" -> DEPLOYMENT;
                    case "load" -> Optional.of(state);
                    case "snapshot" -> new SourceSnapshot(state, publication(table, MEMBERSHIP, scope));
                    default -> throw new AssertionError(method);
                });
        var control = LanceScanTestSupport.control((snapshot, after, limit) -> {
            throw new AssertionError("Capability discovery must not re-enumerate partitions");
        });
        var metadata = new LanceMetadata("lake", warehouse, () -> new LanceCatalogStore(authority), Optional.of(control));
        var selected = LanceReadSelection.capture(new LanceSnapshotResolver.Selection(table,
                Optional.of(publication(table, selectedMembership, scope))));
        return metadata.retainedSnapshotUses(LanceSplitManagerTest.session(tenant), selected);
    }

    private AcceptedSourceSnapshot publication(LanceTableHandle table, String membership, String scope) {
        return new AcceptedSourceSnapshot(DEPLOYMENT, table.tenantId(), table.tableId(), 1, table.datasetUri(),
                table.version(), "_pangrova/prepared/" + membership + ".manifest", new byte[32],
                table.schemaFence(), 70, "V2", membership, 1, scope);
    }
}
