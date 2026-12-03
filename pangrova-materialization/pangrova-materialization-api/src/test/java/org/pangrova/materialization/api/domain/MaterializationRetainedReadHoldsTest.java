package org.pangrova.materialization.api.domain;

import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.ConnectorIntervalEvidence;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.Owner;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission.PhysicalIdentity;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Scope;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Selection;
import org.pangrova.materialization.api.enums.RefreshKind;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Pure domain-shape regression; actual acquisition and connector proof are independently qualified. */
class MaterializationRetainedReadHoldsTest {
    private static final String DIGEST = "a".repeat(64);
    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "raw", "events");
    private static final SourceRef BASE_SOURCE = new SourceRef("iceberg", "lake", "hidden", "base");

    @Test
    void preservesExplicitOriginalRoleShapeAndCanonicalOrder() {
        var scope = scope(RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        var members = members(scope);
        var supplied = new ArrayList<>(List.of(members.get(2), members.get(0), members.get(1)));
        var retained = new MaterializationRetainedReadHolds(scope, supplied);
        supplied.clear();
        assertThat(retained.selections()).containsExactlyElementsOf(members);
        assertThat(retained.selection(RetainedReadRole.BEFORE).readRelationKey()).isEmpty();
        assertThat(retained.selection(RetainedReadRole.TARGET).expectedPin(scope).pinOwner())
                .isNotEqualTo(retained.selection(RetainedReadRole.BEFORE).expectedPin(scope).pinOwner());
        assertThatThrownBy(() -> new MaterializationRetainedReadHolds(scope, members.subList(0, 2)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Incomplete");
        var oldAffected = scope(RefreshKind.INCREMENTAL_AFFECTED_KEY);
        var old = new MaterializationRetainedReadHolds(oldAffected, members(oldAffected));
        assertThat(old.selections()).allSatisfy(member -> assertThat(member.readRelationKey()).isEmpty());
        assertThatThrownBy(() -> new MaterializationRetainedReadHolds(oldAffected, members))
                .hasMessageContaining("relation key");
    }

    @Test
    void requiresDisjointIntervalProofAndActualNumberOfSnapshotScans() {
        var target = identity("file:/fixture/source");
        var base = identity("file:/fixture/base");
        var output = identity("file:/fixture/output");
        var one = new MaterializationReadScope(DIGEST,
                List.of(new MaterializationReadScope.SnapshotMember("lake.hidden.base", 12, "base-identity", DIGEST)));
        var both = new MaterializationReadScope(DIGEST, List.of(
                new MaterializationReadScope.SnapshotMember("lake.raw.events", 13, "target-identity", DIGEST),
                new MaterializationReadScope.SnapshotMember("lake.hidden.base", 12, "base-identity", DIGEST)));
        var interval = new ConnectorIntervalEvidence(ChangeSetMode.PARTITION_REPLACE, DIGEST, DIGEST, "fixture", true);
        var attempt = AttemptId.random();
        var owner = new Owner("fixture", "owner", "incarnation", 1);
        var baseEvidence = new MaterializationPlanAdmission.BaseEvidence(12, base);
        var outputEvidence = new MaterializationPlanAdmission.OutputEvidence(output, DIGEST, DIGEST);
        assertThat(new MaterializationPlanAdmission(attempt, owner, DIGEST, DIGEST, Optional.empty(),
                Optional.of(interval), both, Optional.of(baseEvidence), outputEvidence).connectorInterval())
                .contains(interval);
        assertThatThrownBy(() -> new MaterializationPlanAdmission(attempt, owner, DIGEST, DIGEST, Optional.empty(),
                Optional.of(interval), one, Optional.of(baseEvidence), outputEvidence))
                .hasMessageContaining("scope");
        assertThatThrownBy(() -> new MaterializationPlanAdmission(attempt, owner, DIGEST, DIGEST, Optional.of(DIGEST),
                Optional.of(interval), both, Optional.of(baseEvidence), outputEvidence))
                .hasMessageContaining("Incremental evidence");
        assertThat(target).isNotEqualTo(base);
    }

    @Test
    void appendScopeAndModeCannotBeSubstitutedForSnapshots() {
        var scope = scope(RefreshKind.INCREMENTAL_APPEND_ONLY);
        var hold = new MaterializationRetainedReadHolds(scope, members(scope));
        assertThat(hold.selection(RetainedReadRole.BEFORE).readRelationKey()).isEmpty();
        var target = hold.selection(RetainedReadRole.TARGET);
        var base = hold.selection(RetainedReadRole.BASE_PHYSICAL);
        var before = hold.selection(RetainedReadRole.BEFORE);
        var targetRead = new MaterializationReadScope.SnapshotMember(target.readRelationKey().orElseThrow(),
                target.selectedSnapshot(), target.sourceIdentity(), DIGEST);
        var baseRead = new MaterializationReadScope.SnapshotMember(base.readRelationKey().orElseThrow(),
                base.selectedSnapshot(), base.sourceIdentity(), DIGEST);
        var range = new MaterializationReadScope.AppendMember(targetRead, before.selectedSnapshot(), before.sourceIdentity());
        var read = new MaterializationReadScope(DIGEST, List.of(baseRead, range));
        var wrongRead = new MaterializationReadScope(DIGEST, List.of(baseRead, targetRead));
        var interval = new ConnectorIntervalEvidence(ChangeSetMode.APPEND_ONLY, DIGEST, DIGEST, "fixture", true);
        var baseEvidence = new MaterializationPlanAdmission.BaseEvidence(base.selectedSnapshot(), base.identity());
        var output = new MaterializationPlanAdmission.OutputEvidence(identity("file:/fixture/output"), DIGEST, DIGEST);
        assertThat(new MaterializationPlanAdmission(scope.attempt(), scope.owner(), DIGEST, DIGEST, Optional.empty(),
                Optional.of(interval), read, Optional.of(baseEvidence), output).read()).isEqualTo(read);
        assertThatThrownBy(() -> new MaterializationPlanAdmission(scope.attempt(), scope.owner(), DIGEST, DIGEST,
                Optional.empty(), Optional.of(interval), wrongRead, Optional.of(baseEvidence), output))
                .hasMessageContaining("range member");
        assertThatThrownBy(() -> new ConnectorIntervalEvidence(ChangeSetMode.APPEND_ONLY, DIGEST, DIGEST,
                "fixture", false)).hasMessageContaining("mode");
    }

    @Test
    void acquiredScopeRequiresEveryActualReceiptExactlyOnce() {
        var scope = scope(RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        var original = new MaterializationRetainedReadHolds(scope, members(scope));
        var receipts = new ArrayList<>(original.selections().stream().map(selection ->
                new MaterializationRetainedReadHolds.Receipt(selection.expectedPin(scope), selection.selectedSnapshot(),
                        selection.sourceIdentity(), selection.identity())).toList());
        var acquired = new MaterializationRetainedReadHolds.Acquired(original, receipts);
        var expected = List.copyOf(receipts);
        receipts.clear();
        assertThat(acquired.receipts()).containsExactlyElementsOf(expected);
        assertThat(acquired.heldSources()).containsExactlyElementsOf(expected.stream()
                .map(MaterializationRetainedReadHolds.Receipt::pin).toList());
        assertThatThrownBy(() -> new MaterializationRetainedReadHolds.Acquired(original, expected.subList(0, 2)))
                .hasMessageContaining("original retained role set");
        assertThatThrownBy(() -> new MaterializationRetainedReadHolds.Acquired(original,
                List.of(expected.get(0), expected.get(0), expected.get(2))))
                .hasMessageContaining("original retained role set");
    }

    private static Scope scope(RefreshKind kind) {
        return new Scope(AttemptId.random(), new Owner("fixture", "owner", "incarnation", 1), 1, kind,
                Optional.of(new MaterializationRetainedReadHolds.Base(GenerationId.random(), AttemptId.random())),
                "tenant");
    }

    private static List<Selection> members(Scope scope) {
        var identity = identity("file:/fixture/source");
        var base = identity("file:/fixture/base");
        return List.of(member(scope, RetainedReadRole.TARGET, SOURCE, identity, 11),
                member(scope, RetainedReadRole.BEFORE, SOURCE, identity, 10),
                member(scope, RetainedReadRole.BASE_PHYSICAL, BASE_SOURCE, base, 12));
    }

    private static Selection member(Scope scope, RetainedReadRole role, SourceRef source, PhysicalIdentity identity, long snapshot) {
        return new Selection(role, source, new SourceSnapshotRef("iceberg", "fixture-" + snapshot, DIGEST, DIGEST,
                Instant.EPOCH, true), snapshot, "source-" + snapshot, identity,
                scope.recordsRelationKey(role) ? Optional.of(source.catalog() + "." + source.schema() + "." + source.table())
                        : Optional.empty());
    }

    private static PhysicalIdentity identity(String location) {
        return new PhysicalIdentity(DIGEST, UUID.randomUUID(), location, DIGEST);
    }
}
