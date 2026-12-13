package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.types.enums.PangrovaType;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionTableStateTest {
    private static final String ROOT = "s3://warehouse/data/topic.lance";
    private static final String SCHEMA = "a".repeat(64);
    private static final String PARENT = "b".repeat(64);
    private static final String MEMBERSHIP = "c".repeat(64);
    private static final String SCOPE = "d".repeat(64);

    @Test
    void physicalRewriteCreatesCanonicalNextHandleRatherThanReusingOldPayload() {
        var admitted = admission();
        var old = LanceCatalogStore.decode(admitted.source().table());
        var next = LanceCompactionTableState.replacement(admitted, observed(8, 10, SCHEMA, PARENT));
        var reopened = LanceCatalogStore.decode(next);
        assertThat(next.payload()).isNotEqualTo(admitted.source().table().payload());
        assertThat(reopened.version()).isEqualTo(old.version() + 1);
        assertThat(reopened.revision()).isEqualTo(old.revision() + 1);
        assertThat(reopened.rowCount()).isEqualTo(old.rowCount());
        assertThat(reopened.columns()).isEqualTo(old.columns());
        assertThat(reopened.properties()).isEqualTo(old.properties());
        assertThat(reopened.schemaFence()).isEqualTo(old.schemaFence());
    }

    @Test
    void connectorCannotEncodeDifferentRowsSchemaOrParentAsOrdinaryCompaction() {
        var admitted = admission();
        for (var invalid : List.of(observed(9, 10, SCHEMA, PARENT), observed(8, 11, SCHEMA, PARENT),
                observed(8, 10, SCOPE, PARENT), observed(8, 10, SCHEMA, SCOPE))) {
            assertThatThrownBy(() -> LanceCompactionTableState.replacement(admitted, invalid))
                    .hasMessageContaining("original table");
        }
    }

    private static LanceCompactionAuthority.Admission admission() {
        var hex = HexFormat.of();
        var old = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "topic"), "table-id", ROOT,
                List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER))),
                Map.of(), hex.parseHex(SCHEMA), 7, 9, 10);
        var base = LanceCatalogStore.state(old);
        var reference = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lance", "instance", 1), "tenant",
                base.tableId(), base.generation(), ROOT, base.version(), "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
                hex.parseHex(PARENT), base.schemaSha256(), 32, "V2", MEMBERSHIP, 1, SCOPE);
        var version = LanceCompactionAuthority.version(base.tableId(), base.version(), base.revision());
        var run = new ConnectorMaintenanceRun(new UUID(0, 1), new UUID(0, 2), "owner", 1, version.token());
        var budget = new CompactionPlan.Budget(1, 512, 8, 100, 100, 8, 100);
        return new LanceCompactionAuthority.Admission("principal",
                new CompactionPlan(run, old.tableIdentity().orElseThrow(), version, MEMBERSHIP, budget),
                new SourceSnapshot(base, reference));
    }

    private static LanceCompactionVerifiedClosure.Observed observed(long version, long rows, String schema,
            String parent) {
        return new LanceCompactionVerifiedClosure.Observed(version, rows, 1, parent, schema, MEMBERSHIP, SCOPE,
                List.of(), List.of(new Required(ROOT + "/data/compact.lance", 64)));
    }
}
