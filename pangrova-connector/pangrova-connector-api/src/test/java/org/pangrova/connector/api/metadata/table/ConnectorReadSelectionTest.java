package org.pangrova.connector.api.metadata.table;

import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Value-contract boundaries only; no connector, snapshot, authorization or execution substitute. */
class ConnectorReadSelectionTest {
    private final ConnectorTableHandle handle = new SelectedHandle("source");
    private final ConnectorTableReadMetadata declaration = new ConnectorTableReadMetadata(
            new ConnectorTableMetadata(new SchemaTableName("db", "table"), List.of(), List.of(),
                    Map.of("credential", "must-not-print")), TableDeclarationEvidence.EXACT);

    @Test
    void selectedSnapshotsRequirePositiveExactIdentity() {
        assertThatThrownBy(() -> binding(ReadSnapshotState.SNAPSHOT, OptionalLong.empty(),
                TableStatistics.UNKNOWN, "identity")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> binding(ReadSnapshotState.SNAPSHOT, OptionalLong.of(0),
                TableStatistics.UNKNOWN, "identity")).isInstanceOf(IllegalArgumentException.class);
        assertThat(binding(ReadSnapshotState.SNAPSHOT, OptionalLong.of(1),
                TableStatistics.UNKNOWN, "identity").snapshotId()).hasValue(1);
    }

    @Test
    void emptyMeansProvenZeroNotUnknownOrUnspecifiedLive() {
        assertThatThrownBy(() -> binding(ReadSnapshotState.EMPTY, OptionalLong.empty(),
                TableStatistics.UNKNOWN, "identity")).isInstanceOf(IllegalArgumentException.class);
        var empty = binding(ReadSnapshotState.EMPTY, OptionalLong.empty(),
                new TableStatistics(0, 0, 0, Map.of()), "identity");
        assertThat(empty.statistics().rowCount()).isZero();
        assertThat(empty.snapshotId()).isEmpty();
    }

    @Test
    void unversionedAndMetadataSourcesCannotInventADataSnapshot() {
        assertThatThrownBy(() -> binding(ReadSnapshotState.METADATA, OptionalLong.of(1),
                TableStatistics.UNKNOWN, "metadata")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> binding(ReadSnapshotState.UNVERSIONED, OptionalLong.of(1),
                TableStatistics.UNKNOWN, "")).isInstanceOf(IllegalArgumentException.class);
        assertThat(binding(ReadSnapshotState.UNVERSIONED, OptionalLong.empty(),
                TableStatistics.UNKNOWN, "").state()).isEqualTo(ReadSnapshotState.UNVERSIONED);
    }

    @Test
    void missingEvidenceAndOtherNegativeEstimatesAreRejected() {
        assertThatThrownBy(() -> binding(ReadSnapshotState.SNAPSHOT, OptionalLong.of(1),
                TableStatistics.UNKNOWN, " ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> binding(ReadSnapshotState.UNVERSIONED, OptionalLong.empty(),
                new TableStatistics(-2, -1, -1, Map.of()), "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> binding(ReadSnapshotState.UNVERSIONED, OptionalLong.empty(),
                new TableStatistics(-1, -2, -1, Map.of()), "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TableStatistics(-1, -1, -2, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void existingStatisticsConstructorsPreserveUnknownSourceUnitSemantics() {
        assertThat(new TableStatistics(100, 800).sourceWorkUnits()).isEqualTo(-1);
        assertThat(new TableStatistics(100, 800, Map.of()).sourceWorkUnits()).isEqualTo(-1);
    }

    @Test
    void schemaEvidenceMustMatchTheExactSelectedDeclaration() {
        var field = new ConnectorTableMetadata.Column("email",
                org.pangrova.types.enums.PangrovaType.VARCHAR, java.util.OptionalInt.of(0));
        var evidence = new ConnectorReadSchemaIdentity(new TableIdentity("FORMAT", "owner", "location", "schema"),
                "allocator", List.of(field), FieldIdStability.SELECTED_SOURCE);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source",
                java.util.Optional.of(evidence), java.util.Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("db", "table"),
                List.of("email"), List.of(field), Map.of());
        var unavailable = new ConnectorTableReadMetadata(metadata,
                TableDeclarationEvidence.UNAVAILABLE);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, unavailable, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source",
                java.util.Optional.of(evidence), java.util.Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        var exact = new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN,
                ReadSnapshotState.UNVERSIONED, OptionalLong.empty(), "",
                java.util.Optional.of(evidence), java.util.Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThat(new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "source",
                java.util.Optional.of(evidence), java.util.Optional.empty(), Optional.empty()).schemaIdentity()).containsSame(evidence);
    }

    @Test
    void physicalOwnerRequiresCompleteExactReadAndEmptyOwnerEquality() {
        var field = new ConnectorTableMetadata.Column("email",
                org.pangrova.types.enums.PangrovaType.VARCHAR, java.util.OptionalInt.of(0));
        var schema = new ConnectorReadSchemaIdentity(new TableIdentity("FORMAT", "owner", "location", "schema"),
                "allocator", List.of(field), FieldIdStability.SELECTED_SOURCE);
        var exact = new ConnectorTableReadMetadata(new ConnectorTableMetadata(new SchemaTableName("db", "table"),
                List.of("email"), List.of(field), Map.of()), TableDeclarationEvidence.EXACT);
        var owner = new PhysicalSourceOwner("a".repeat(64));
        assertThat(new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(1), "selected-source", Optional.of(schema), Optional.empty(),
                Optional.of(owner)).physicalOwner()).contains(owner);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(1), "selected-source", Optional.empty(),
                Optional.empty(), Optional.of(owner))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN,
                ReadSnapshotState.METADATA, OptionalLong.empty(), "selected-source", Optional.of(schema),
                Optional.empty(), Optional.of(owner))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, exact, TableStatistics.UNKNOWN,
                ReadSnapshotState.UNVERSIONED, OptionalLong.empty(), "", Optional.of(schema),
                Optional.empty(), Optional.of(owner))).isInstanceOf(IllegalArgumentException.class);
        var empty = new TableStatistics(0, 0, 0, Map.of());
        assertThat(new ConnectorReadSelection(handle, exact, empty, ReadSnapshotState.EMPTY,
                OptionalLong.empty(), owner.identity(), Optional.of(schema), Optional.empty(),
                Optional.of(owner)).physicalOwner()).contains(owner);
        assertThatThrownBy(() -> new ConnectorReadSelection(handle, exact, empty, ReadSnapshotState.EMPTY,
                OptionalLong.empty(), "other", Optional.of(schema), Optional.empty(),
                Optional.of(owner))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PhysicalSourceOwner("not-a-canonical-owner"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void descriptionsDoNotExposeConnectorCredentials() {
        var selected = binding(ReadSnapshotState.SNAPSHOT, OptionalLong.of(1),
                TableStatistics.UNKNOWN, "identity");
        assertThat(selected.toString()).contains("db.table", "SNAPSHOT").doesNotContain("must-not-print", "credential");
    }

    private ConnectorReadSelection binding(ReadSnapshotState state, OptionalLong snapshot,
            TableStatistics statistics, String evidence) {
        return new ConnectorReadSelection(handle, declaration, statistics, state, snapshot, evidence,
                java.util.Optional.empty(), java.util.Optional.empty(), Optional.empty());
    }

    private record SelectedHandle(String identity) implements ConnectorTableHandle {}
}
