package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LancePublishedSchemaAlterTest {
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("lake", "deployment", 1);
    private static final String SCOPE = "a".repeat(64);

    @Test
    void alterRequiresAnAcceptedTargetOnTheOriginalStorageRoute() {
        var original = new LanceCatalogStore.Snapshot(table(), reference(table(), SCOPE, "b".repeat(64)));
        var intent = LanceSchemaEvolutionPlan.renameIntent("execution", original,
                new SourceSchemaEvolutionIntent.RenameColumn(42, "score", "points"), digest(2));
        var target = LanceCatalogStore.decode(intent.target());
        var accepted = reference(target, SCOPE, "c".repeat(64));
        LancePublishedSchemaAlter.requirePublication(intent, new SourceSnapshot(intent.target(), accepted));
        for (var invalid : List.of(intent.base(), new SourceSnapshot(intent.base().table(), accepted),
                new SourceSnapshot(intent.target(), original.reference()),
                new SourceSnapshot(intent.target(), reference(target, "d".repeat(64), "c".repeat(64))),
                new SourceSnapshot(intent.target(), reference(target, SCOPE, original.reference().membershipId())))) {
            assertThatThrownBy(() -> LancePublishedSchemaAlter.requirePublication(intent, invalid))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted target");
        }
    }

    @Test
    void userCannotRenameTheRetainedIdentityEvenBeforePublication() {
        assertThatThrownBy(() -> LanceSchemaEvolutionPlan.rename(table(), RetainedLogicalRowIdentity.FIELD_NAME, "id"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reserved");
    }

    @Test
    void publishedWideningRetainsColumnOrderAndRejectsUnsupportedConversions() {
        var original = table();
        var columns = List.of(original.columns().get(0),
                LanceColumn.from(new ConnectorTableMetadata.Column("score", PangrovaType.INTEGER)));
        var accepted = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                original.tableId(), original.datasetUri(), columns, original.properties(), original.schemaFence(),
                original.version(), original.revision(), original.rowCount());
        var target = new ConnectorTableMetadata.Column("score", PangrovaType.BIGINT);
        org.assertj.core.api.Assertions.assertThat(LanceSchemaEvolutionPlan.widen(accepted, target).columns())
                .containsExactlyElementsOf(original.columns());
        assertThatThrownBy(() -> LanceSchemaEvolutionPlan.widen(original, target))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> LanceSchemaEvolutionPlan.widen(accepted,
                new ConnectorTableMetadata.Column("score", PangrovaType.SMALLINT)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static LanceTableHandle table() {
        var columns = List.of(RetainedLogicalRowIdentity.FIELD_NAME, "score").stream()
                .map(name -> LanceColumn.from(new ConnectorTableMetadata.Column(name, PangrovaType.BIGINT))).toList();
        return new LanceTableHandle("lake", "tenant", new SchemaTableName("db", "records"), "table-id",
                "s3://bucket/warehouse/records", columns, Map.of(), digest(1), 1, 2, 12);
    }

    private static AcceptedSourceSnapshot reference(LanceTableHandle table, String scope, String member) {
        return new AcceptedSourceSnapshot(DEPLOYMENT, table.tenantId(), table.tableId(), 1, table.datasetUri(),
                table.version(), "_pangrova/prepared/" + member + ".manifest", digest((int) table.version() + 10),
                table.schemaFence(), 512, "V2", member, 1, scope);
    }

    private static byte[] digest(int value) {
        byte[] digest = new byte[32];
        digest[0] = (byte) value;
        return digest;
    }
}
