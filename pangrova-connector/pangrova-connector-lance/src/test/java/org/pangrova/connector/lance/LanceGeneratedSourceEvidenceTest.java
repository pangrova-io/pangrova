package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.enums.PangrovaType;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class LanceGeneratedSourceEvidenceTest {
    @Test
    void officialFieldProvenanceDoesNotRewriteTheOriginalAdmittedDeclaration() {
        var table = new SchemaTableName("data", "documents");
        var definition = List.of(LanceColumn.from(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER)),
                LanceColumn.from(new ConnectorTableMetadata.Column("text", PangrovaType.VARCHAR)));
        var historical = selected(table, definition, 3, "old-schema");
        var read = LanceReadSelection.capture(historical);
        var name = new QualifiedTableName("lake", "data", "documents");
        var declaration = WriteDeclarationSnapshot.capture(name, read.declaration().requireExactDeclaration(),
                new byte[] {1}, true);
        // This test verifies the Java shape after the official observer has returned its IDs;
        // the independent Native SDK fixture proves their actual extraction.
        var evidence = LanceGeneratedSourceEvidence.capture(historical, read,
                List.of(new NativeDatasetOriginalField(7, "id"), new NativeDatasetOriginalField(42, "text")));
        assertThat(evidence.schema().fields().stream().map(column -> column.fieldId().orElseThrow()).toList())
                .containsExactly(7, 42);
        assertThat(read.schemaIdentity()).isEmpty();
        assertThat(read.physicalOwner()).isEmpty();
        assertThat(read.declaration().metadata().typedColumns().stream().allMatch(column -> column.fieldId().isEmpty()))
                .isTrue();
        assertThat(WriteDeclarationSnapshot.capture(name, read.declaration().requireExactDeclaration(),
                new byte[] {1}, true)).isEqualTo(declaration);
        // The original same physical table/incarnation has an independent namespace across accepted versions.
        var later = selected(table, definition, 4, "new-schema");
        assertThat(LanceGeneratedSourceEvidence.physicalOwner(later.publication().orElseThrow()))
                .isEqualTo(evidence.owner());
        assertThat(historical.sourceIdentity()).isNotEqualTo(later.sourceIdentity());
    }

    private static LanceSnapshotResolver.Selection selected(SchemaTableName table, List<LanceColumn> columns,
            long version, String schema) {
        var sha = HexFormat.of().parseHex(Sha256Digests.sha256Hex(schema));
        var membership = Sha256Digests.sha256Hex("original-version-" + version);
        String uri = "s3://bucket/warehouse/documents.lance";
        var handle = new LanceTableHandle("lake", "tenant", table, "table-uuid", uri, columns,
                Map.of(), sha, version, version, 5);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 1),
                "tenant", "table-uuid", 1, uri, version, "_pangrova/prepared/" + membership + ".manifest",
                HexFormat.of().parseHex(Sha256Digests.sha256Hex(membership)), sha, 64, "V2",
                membership, 1, Sha256Digests.sha256Hex("scope"));
        return new LanceSnapshotResolver.Selection(handle, Optional.of(source));
    }
}
