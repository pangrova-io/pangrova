package org.pangrova.coordinator.query.execution.split;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedScanEvidenceQueryCaptureTest {
    private static final String CATALOG = "c".repeat(64);

    @Test
    void capturesOnlyItsBoundReadSnapshotAndObservedDeployment() {
        var scan = source("records", "records", true);
        var result = RetainedScanEvidence.captureSources(List.of(scan), ignored -> CATALOG);
        var key = result.get("lake.raw.records");
        assertThat(key.snapshot()).isEqualTo(13L);
        assertThat(key.sourceIdentity()).isEqualTo("original-publication");
        assertThat(key.catalogSha256()).isEqualTo(CATALOG);
        assertThatThrownBy(() -> result.clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void missingPhysicalOwnerOrChangedDeclarationCannotJoinOriginalRead() {
        for (var scan : List.of(source("records", "records", false), source("records", "replacement", true))) {
            assertThatThrownBy(() -> RetainedScanEvidence.captureSources(List.of(scan), ignored -> CATALOG))
                    .hasMessageContaining("not an exact complete snapshot");
        }
        var scan = source("records", "records", true);
        assertThatThrownBy(() -> RetainedScanEvidence.captureSources(List.of(scan, scan), ignored -> CATALOG))
                .hasMessageContaining("Duplicate scan");
    }

    @Test
    void acceptedInsertRetainedScopeBindsTheExactRowDeltaSnapshotAndRefusesOtherReads() {
        var scan = source("records", "records", true);
        var member = new MaterializationReadScope.SnapshotMember(
                "lake.raw.records", 13L, "original-publication", CATALOG);
        var scope = new MaterializationReadScope("e".repeat(64), List.of(member));
        assertThat(RetainedScanEvidence.require(scope, scan)).isEqualTo(member);
        assertThatThrownBy(() -> RetainedScanEvidence.require(
                new MaterializationReadScope("e".repeat(64), List.of(new MaterializationReadScope.SnapshotMember(
                        "lake.raw.records", 14L, "original-publication", CATALOG))), scan))
                .hasMessageContaining("lost exact source binding");
        assertThatThrownBy(() -> RetainedScanEvidence.require(
                new MaterializationReadScope("e".repeat(64), List.of(new MaterializationReadScope.SnapshotMember(
                        "lake.raw.records", 13L, "replacement-publication", CATALOG))), scan))
                .hasMessageContaining("lost exact source binding");
        var range = new MaterializationReadScope.AppendMember(member, 12L, "before-publication");
        var append = new MaterializationReadScope("e".repeat(64), List.of(range,
                new MaterializationReadScope.SnapshotMember("lake.raw.other", 13L, "original-publication", CATALOG)));
        assertThatThrownBy(() -> RetainedScanEvidence.require(append, scan))
                .hasMessageContaining("lost exact source binding");
    }

    private static SplitSourceDescriptor source(String expected, String actual, boolean hasOwner) {
        return source(expected, actual, hasOwner, 13L);
    }

    private static SplitSourceDescriptor source(String expected, String actual, boolean hasOwner, long snapshot) {
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.of(1), null));
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName("raw", actual), List.of("id"), columns, Map.of()), TableDeclarationEvidence.EXACT);
        var schema = new ConnectorReadSchemaIdentity(new TableIdentity("TEST", "table-id", "file:///records", "schema-1"),
                "test-namespace", columns, FieldIdStability.SELECTED_SOURCE);
        var owner = hasOwner ? Optional.of(new PhysicalSourceOwner("a".repeat(64))) : Optional.<PhysicalSourceOwner>empty();
        var selected = new ConnectorReadSelection(new ConnectorTableHandle() {}, declaration,
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(snapshot), "original-publication",
                Optional.of(schema), Optional.empty(), owner);
        return new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", expected)),
                Constraint.EMPTY, List.of("id"), Optional.of(selected));
    }
}
