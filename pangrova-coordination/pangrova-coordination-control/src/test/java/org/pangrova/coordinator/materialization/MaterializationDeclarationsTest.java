package org.pangrova.coordinator.materialization;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.result.CoordinatorResultTestAccess;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationDeclaration;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.api.enums.RefreshMode;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationDeclarationsTest {
    private static final Instant CREATED = Instant.ofEpochSecond(110);
    private static final Instant PUBLISHED = CREATED.plusSeconds(9);
    private static final UUID GENERATION = UUID.fromString("342f1c07-24d8-4d9c-8484-fce3dc7acd2e");

    private static final long REVISION = 9_007_199_254_740_993L;
    private static final List<String> COLUMNS = List.of(
            "name", "tenant_id", "kind", "state", "object_revision", "definition_revision", "definer",
            "security_mode", "requested_refresh_mode", "requested_incremental_strategy",
            "active_attempt_id", "active_attempt_state", "active_attempt_trigger", "effective_refresh_kind",
            "active_attempt_definition_revision", "active_attempt_base_object_revision",
            "active_attempt_matches_current_revision", "published_generation", "published_definition_revision",
            "published_refresh_kind", "published_table", "published_at", "published_readable",
            "source_freshness", "source_observed_at", "schedule_state", "schedule_version",
            "target_lag", "next_due_at", "last_success_at", "consecutive_failures", "created_at", "updated_at");
    private static final Set<String> BIGINT = Set.of(
            "object_revision", "definition_revision", "active_attempt_definition_revision",
            "active_attempt_base_object_revision", "published_definition_revision", "schedule_version");
    private static final Set<String> BOOLEAN = Set.of("active_attempt_matches_current_revision", "published_readable");

    private static MaterializationDeclaration.Status status(boolean dynamic, long epoch, boolean suspended,
            Instant created, Instant updated, Optional<MaterializationDeclaration.Generation> published) {
        return MaterializationDeclarations.status(MaterializationId.parse("tenant-a/lake.raw.totals"), dynamic,
                new UUID(4, 2), "alice", dynamic ? Duration.ofMinutes(5) : Duration.ZERO,
                Optional.empty(), Optional.empty(), epoch, suspended, created, updated, published);
    }

    private static MaterializationDeclarations.Observed observed(MaterializationDeclaration.Status row){
        var source=row.schedule();
        var published=row.generation().map(MaterializationDeclaration.Generation::publishedAt);
        boolean awaiting=source.targetLag().isPresent()&&published.isEmpty();
        boolean active=source.targetLag().isPresent()&&published.isPresent()&&!row.object().state().equals(org.pangrova.materialization.api.enums.ObjectState.SUSPENDED);
        var state=active?ScheduleState.ACTIVE:source.state();
        var due=active?published.map(at->at.plus(source.targetLag().orElseThrow().value())):Optional.<Instant>empty();
        var schedule=new org.pangrova.materialization.api.domain.Schedule(row.object().id(),source.targetLag(),due,published,0,state,Optional.empty(),source.version());
        var status=new MaterializationDeclaration.Status(row.object(),schedule,row.generation());
        return new MaterializationDeclarations.Observed(status,awaiting?"AWAITING_PUBLICATION":state.name(),
                published.map(at->org.pangrova.materialization.api.enums.RefreshKind.FULL));
    }

    @Test
    void pendingDeclarationKeepsTheRequestedLagWithoutAdvertisingAReadableGeneration() {
        var pending = status(true, 0, false, CREATED, CREATED, Optional.empty());
        var all = MaterializationDeclarations.result(Optional.empty(), null, List.of(observed(pending)));
        assertThat(all.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("state")).isEqualTo("CREATING");
            assertThat(row.getString("target_lag")).isEqualTo("PT5M");
            assertThat(row.getString("schedule_state")).isEqualTo("AWAITING_PUBLICATION");
            assertThat(row.getString("published_generation")).isNull();
            assertThat(row.getBoolean("published_readable")).isFalse();
        });
        assertThat(MaterializationDeclarations.result(Optional.of(true), null, List.of(observed(pending))).rows()).isEmpty();
    }

    @Test
    void publicationIsVisibleAcrossSuspensionButCannotMasqueradeAsAnotherKindOrGeneration() {
        var selected = Optional.of(new MaterializationDeclaration.Generation(GENERATION, PUBLISHED));
        for (boolean suspended : List.of(false, true)) {
            var row = status(false, 3, suspended, CREATED, PUBLISHED.plusSeconds(2), selected);
            var show = MaterializationDeclarations.result(Optional.of(false), "lake.raw.%", List.of(observed(row)));
            assertThat(show.rows()).singleElement().satisfies(value -> {
                assertThat(value.getString("mv_name")).isEqualTo("lake.raw.totals");
                assertThat(value.getString("state")).isEqualTo(suspended ? "SUSPENDED" : "ACTIVE");
                assertThat(value.getString("published_generation")).isEqualTo(GENERATION.toString());
                assertThat(value.getString("published_at")).isEqualTo(PUBLISHED.toString());
                assertThat(value.getString("published_refresh_kind")).isEqualTo("FULL");
                assertThat(value.getString("published_table")).isEqualTo(
                        "lake.__pangrova_materializations.__pangrova_mat_342f1c0724d84d9c8484fce3dc7acd2e");
                assertThat(value.getBoolean("published_readable")).isTrue();
                assertThat(value.getString("source_freshness")).isEqualTo("NOT_OBSERVED");
                assertThat(value.getString("last_success_at")).isEqualTo(PUBLISHED.toString());
            });
            assertThat(MaterializationDeclarations.result(Optional.of(true), null, List.of(observed(row))).rows()).isEmpty();
            assertThat(MaterializationDeclarations.result(Optional.of(false), "other%", List.of(observed(row))).rows()).isEmpty();
            assertThatThrownBy(() -> new MaterializationDeclaration.Status(row.object(), row.schedule(),
                    Optional.of(new MaterializationDeclaration.Generation(new UUID(1, 2), PUBLISHED))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> status(false, 0, false, CREATED, PUBLISHED, selected))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> status(false, 2, false, CREATED, CREATED, selected))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void currentObservedIncrementalGenerationAndScheduleAreNotGuessedFromMode(){
        var row=observed(status(true,3,false,CREATED,PUBLISHED,Optional.of(new MaterializationDeclaration.Generation(GENERATION,PUBLISHED))));
        var selected=new MaterializationDeclarations.Observed(row.status(),row.schedulePhase(),
                Optional.of(org.pangrova.materialization.api.enums.RefreshKind.INCREMENTAL_PARTITION_REPLACE));
        assertThat(MaterializationDeclarations.result(Optional.of(true),null,List.of(selected)).rows()).singleElement().satisfies(result->{
            assertThat(result.getString("published_refresh_kind")).isEqualTo("INCREMENTAL_PARTITION_REPLACE");
            assertThat(result.getString("schedule_state")).isEqualTo("ACTIVE");
            assertThat(result.getString("next_due_at")).isEqualTo(PUBLISHED.plus(Duration.ofMinutes(5)).toString());
        });
    }

    @Test
    void originalReplacementDefinitionOrdinalRemainsDistinctFromRefreshAndControlEpochs(){
        var selected=Optional.of(new MaterializationDeclaration.Generation(GENERATION,PUBLISHED));
        var row=MaterializationDeclarations.status(MaterializationId.parse("tenant-a/lake.raw.totals"),false,
                new UUID(4,2),"alice",Duration.ZERO,Optional.empty(),Optional.empty(),REVISION,false,
                CREATED,PUBLISHED,selected,2);
        assertThat(MaterializationDeclarations.result(Optional.of(false),null,List.of(observed(row))).rows())
                .singleElement().satisfies(value->{
                    assertThat(value.getLong("object_revision")).isEqualTo(REVISION);
                    assertThat(value.getLong("definition_revision")).isEqualTo(2L);
                    assertThat(value.getLong("published_definition_revision")).isEqualTo(2L);
                });
        assertThatThrownBy(()->MaterializationDeclarations.status(MaterializationId.parse("tenant-a/lake.raw.totals"),false,
                new UUID(4,2),"alice",Duration.ZERO,Optional.empty(),Optional.empty(),1,false,
                CREATED,PUBLISHED,selected,2)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void currentBusinessDeclarationRetainsExactSqlAndArrowResults() {
        var pending = status(true, REVISION, false, CREATED, CREATED, Optional.empty());
        var active = status(false, REVISION, false, CREATED, PUBLISHED,
                Optional.of(new MaterializationDeclaration.Generation(GENERATION, PUBLISHED)));
        var result = MaterializationDeclarations.result(Optional.empty(), null, List.of(observed(pending),observed(active)));
        assertThat(result.columnNames()).containsExactlyElementsOf(COLUMNS);
        assertThat(result.rows()).hasSize(2);
        assertThat(result.rows().get(0).getRaw("published_readable")).isEqualTo(Boolean.FALSE);
        assertThat(result.rows().get(0).getRaw("published_generation")).isNull();
        assertThat(result.rows().get(1).getRaw("published_readable")).isEqualTo(Boolean.TRUE);
        for (var row : result.rows()) {
            assertThat(row.getRaw("object_revision")).isEqualTo(REVISION);
            assertThat(row.getRaw("definition_revision")).isEqualTo(1L);
            assertThat(row.getRaw("active_attempt_matches_current_revision")).isNull();
            assertThat(row.getString("source_freshness")).isEqualTo("NOT_OBSERVED");
        }
        CoordinatorResultTestAccess.withControlResult(result, root -> {
            assertThat(root.getSchema().getFields()).extracting(field -> field.getName())
                    .containsExactlyElementsOf(COLUMNS);
            assertThat(root.getSchema().getFields()).allSatisfy(field -> {
                ArrowType type = BIGINT.contains(field.getName()) ? new ArrowType.Int(64, true)
                        : BOOLEAN.contains(field.getName()) ? ArrowType.Bool.INSTANCE
                        : field.getName().equals("consecutive_failures") ? new ArrowType.Int(32, true)
                        : ArrowType.Utf8.INSTANCE;
                assertThat(field.getType()).isEqualTo(type);
            });
            assertThat(root.getRowCount()).isEqualTo(2);
            var revisions = (BigIntVector) root.getVector("object_revision");
            assertThat(revisions.get(0)).isEqualTo(REVISION);
            assertThat(revisions.get(1)).isEqualTo(REVISION);
        });

        var empty = MaterializationDeclarations.result(Optional.of(true), null, List.of(observed(pending)));
        CoordinatorResultTestAccess.withControlResult(empty, root -> {
            assertThat(root.getRowCount()).isZero();
            assertThat(root.getSchema().getFields()).hasSize(COLUMNS.size());
            assertThat(root.getSchema().getFields().get(0).getName()).isEqualTo("dt_name");
            assertThat(root.getVector("definition_revision")).isInstanceOf(BigIntVector.class);
        });
    }

    @Test
    void invalidObservationStillPrecedesInvalidRefreshConfiguration() {
        var id = MaterializationId.parse("tenant-a/lake.raw.totals");
        var published = Optional.of(new MaterializationDeclaration.Generation(GENERATION, PUBLISHED));
        assertThatThrownBy(() -> MaterializationDeclarations.status(id, true, new UUID(4, 2), "alice",
                Duration.ZERO, Optional.of(RefreshMode.CDC), Optional.of(IncrementalStrategy.APPEND_ONLY),
                0, false, CREATED, PUBLISHED, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Published generation outside its declaration");
        assertThatThrownBy(() -> MaterializationDeclarations.status(id, true, new UUID(4, 2), "alice",
                Duration.ZERO, Optional.of(RefreshMode.CDC), Optional.of(IncrementalStrategy.APPEND_ONLY),
                1, false, CREATED, PUBLISHED, published))
                .isInstanceOf(MaterializationException.class);
    }
}
