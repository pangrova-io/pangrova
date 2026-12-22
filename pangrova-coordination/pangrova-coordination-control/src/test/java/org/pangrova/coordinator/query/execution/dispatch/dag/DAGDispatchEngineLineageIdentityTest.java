package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.types.enums.PangrovaType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Metadata relation splits may name per-record publications; lineage keeps the pinned relation identity. */
class DAGDispatchEngineLineageIdentityTest {

    @Test
    void metadataRelationsUseTheAdmittedRelationIdentityInsteadOfPerRecordRevisions() {
        var handle = new ConnectorTableHandle() {};
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                new SchemaTableName("db", "docs$snapshots"), List.of("snapshot_id"),
                List.of(new ConnectorTableMetadata.Column("snapshot_id", PangrovaType.BIGINT)), Map.of()),
                TableDeclarationEvidence.EXACT);
        var metadataBinding = new ConnectorReadSelection(handle, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.METADATA, OptionalLong.empty(), "paimon-history:boundary",
                Optional.empty(), Optional.empty(), Optional.empty());
        var metadataRelation = new SplitSourceDescriptor(
                new PlanningRelationAuthority(new QualifiedTableName("lake", "db", "docs"),
                        RelationName.metadata("docs", MetadataTableKind.SNAPSHOTS)),
                Constraint.EMPTY, List.of("snapshot_id"), Optional.of(metadataBinding));
        var dataBinding = new ConnectorReadSelection(handle, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(7), "paimon-publication-v1:revision:fingerprint",
                Optional.empty(), Optional.empty(), Optional.empty());
        var dataRelation = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "db", "orders")), Constraint.EMPTY, List.of("snapshot_id"), Optional.of(dataBinding));

        assertThat(DAGDispatchEngine.metadataRelationRevisions(List.of(metadataRelation, dataRelation)))
                .containsExactly(Map.entry("lake.db.docs$snapshots", "paimon-history:boundary"));
    }
}
