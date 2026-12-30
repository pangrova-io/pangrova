package org.pangrova.testing.integration.catalog;

import java.util.List;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.PaimonRetainedFileScan;
import org.pangrova.coordinator.feature.DatasetSelectedSourceEvidence;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.v2.DataSplit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks the inspected SDK declaration against the plan authorized by the live query owner. */
final class PaimonRetainedSelectionTests {
    private PaimonRetainedSelectionTests() {}

    static ConnectorReadSelection verify(AuthorizedRelation relation, PaimonRetainedFileScan reader,
            PaimonRetainedPublication proof, DatasetSourceHold hold, List<DataSplit> splits) throws Exception {
        var selection = reader.readSelection();
        assertThat(reader.readSelection()).isEqualTo(selection);
        return verifySelected(relation, selection, proof, hold, splits);
    }

    static ConnectorReadSelection verifySelected(AuthorizedRelation relation, ConnectorReadSelection selection,
            PaimonRetainedPublication proof, DatasetSourceHold hold, List<DataSplit> splits) throws Exception {
        var schema = selection.schemaIdentity().orElseThrow();
        assertThat(schema.tableIdentity().formatTableUuid()).isEqualTo(proof.root().tableUuid().toString());
        assertThat(schema.tableIdentity().location()).isEqualTo(proof.root().scope().tableRoot());
        assertThat(schema.tableIdentity().schemaFingerprint()).isEqualTo(proof.root().schemaFingerprint());
        assertThat(schema.stability()).isEqualTo(FieldIdStability.SELECTED_SOURCE);
        assertThat(selection.sourceIdentity()).isEqualTo(hold.readIdentity());
        assertThat(selection.declaration().metadata().columns()).containsExactly("id", "region");
        assertThat(schema.fields()).allMatch(field -> field.fieldId().isPresent());
        assertThat(schema.fields().stream().map(field -> field.fieldId().orElseThrow()).toList())
                .doesNotHaveDuplicates();
        assertThat(selection.declaration().metadata().properties()).containsEntry("file.format", "parquet");
        assertThat(selection.handle().partitionKeys()).containsExactly("region");
        assertThat(selection.statistics().sourceWorkUnits()).isEqualTo(splits.size());
        assertThat(selection.handle().withTimeTravelSnapshot(Long.toString(proof.snapshot()))).isSameAs(selection.handle());
        assertThatThrownBy(() -> selection.handle().withTimeTravelSnapshot(Long.toString(proof.snapshot() + 1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("immutable");
        assertThat(selection.handle().capabilities()).isEqualTo(
                org.pangrova.connector.api.metadata.table.TableCapabilities.UNSUPPORTED);
        verifyOrdinaryAdapterRejects(selection);

        var root = proof.root();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table());
        assertThat(relation.requireReadPermissions()).singleElement().satisfies(permission -> {
            assertThat(permission.table()).isEqualTo(source);
            assertThat(permission.columns()).containsExactlyInAnyOrder("id", "region");
        });
        assertThat(relation.sources()).hasSize(1);
        var scan = relation.sources().get(0);
        assertThat(scan.readBinding()).contains(selection);
        assertThat(relation.sourceSchemas()).containsOnlyKeys(source.toString());
        assertThat(relation.observedPolicies().get(source.toString()).rowFilter())
                .hasValueSatisfying(filter -> assertThat(filter).contains("retained-region"));
        var expected = relation.sourceSchemas().get(source.toString());
        DatasetSelectedSourceEvidence.requireSelection(hold, scan, expected);
        splits.forEach(split -> DatasetSelectedSourceEvidence.requireSplit(hold, split));
        return selection;
    }

    private static void verifyOrdinaryAdapterRejects(ConnectorReadSelection selection) throws Exception {
        var path = java.nio.file.Files.createTempDirectory("paimon-ordinary-selector");
        try (var catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                new org.apache.paimon.fs.local.LocalFileIO(), new org.apache.paimon.fs.Path(path.toString()));
                var registry = new org.pangrova.connector.paimon.PaimonSplitRegistry()) {
            var ordinary = new org.pangrova.connector.paimon.PaimonMetadata(catalog, "lake", registry);
            assertThatThrownBy(() -> ordinary.validateReadBinding(null, selection))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("catalog-selected SDK handle");
        } finally {
            try (var paths = java.nio.file.Files.walk(path)) {
                for (var item : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    java.nio.file.Files.deleteIfExists(item);
                }
            }
        }
    }
}
