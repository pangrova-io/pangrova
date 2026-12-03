package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.ExecutionRequest;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeCtasSelectionTest {
    @Test
    void affectedKeysAreReplacementNotAppendRanges() {
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.APPEND_ONLY)).isTrue();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.PARTITION_REPLACE)).isFalse();
        assertThat(NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.AFFECTED_KEY)).isFalse();
        assertThatThrownBy(() -> NativeCtasExecutionEngine.usesAppendRange(ChangeSetMode.CDC))
                .hasMessageContaining("qualified execution");
    }

    @Test
    void reservedEmptySourceFailsBeforeAnyNativePlanningOrDispatch() {
        var now = Instant.now();
        var source = new SourceRef("iceberg", "lake", "db", "events");
        var empty = new SourceSnapshotRef("iceberg", SourceSnapshotRef.EMPTY_TOKEN_PREFIX + "identity",
                "schema", "policy", now, true);
        var vector = new SourceVector(Map.of(source, empty), 1);
        var object = new MaterializationId(new TenantId("tenant"), QualifiedName.parse("lake.db.derived"));
        var definer = new Principal("reader");
        var incarnation = new IncarnationId(UUID.randomUUID());
        var header = MaterializationObject.creating(object, MaterializationKind.DYNAMIC_TABLE, incarnation,
                definer, SecurityMode.DEFINER, RefreshMode.FULL, Optional.empty(), now);
        String sql = "SELECT id FROM lake.db.events";
        var definition = new DefinitionRevision(object, 1, sql, new DefinitionFingerprint(sql, "plan"),
                new OutputSchema(List.of(new ColumnDefinition("id", "BIGINT", true, 0))),
                Set.of(source), Set.of(), new PolicySnapshot(Map.of(source, "policy")),
                SecurityMode.DEFINER, definer, Map.of(), now);
        var id = new AttemptId(UUID.randomUUID());
        var candidate = new PhysicalTableRef("lake", InternalNamespace.SCHEMA_NAME,
                InternalNamespace.candidateTableName(UUID.randomUUID().toString().replace("-", "")));
        var fence = new ExecutionFence("query", 1, now.plusSeconds(120));
        var attempt = RefreshAttempt.reserve(id, new CommandId("empty-source"), header, definition, definer,
                new RefreshAttempt.AttemptScope(Optional.empty(), RefreshKind.FULL, vector,
                        TriggerKind.MANUAL, fence, candidate), now);
        var capability = new MaterializationWriteCapability(object, incarnation, 1, id, candidate,
                new GenerationId(UUID.randomUUID()), vector.canonicalHash(), definer, 1, now, now.plusSeconds(120));
        var request = new ExecutionRequest(attempt, definition, capability, Map.of(), Optional.empty(),
                List.of(new PinnedSource(object.tenant().value(), source, empty, id.value().toString())), Optional.empty());
        // No data-plane services may be consulted for this unqualified retained source.
        var engine = new NativeCtasExecutionEngine(null, null, null, null, null);
        assertThatThrownBy(() -> engine.execute(request)).isInstanceOf(MaterializationException.class)
                .hasMessageContaining("exact empty-source selection");
    }
}
