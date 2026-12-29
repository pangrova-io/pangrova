package org.pangrova.coordinator.materialization;

import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.ScheduleState;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaterializationDeclarationsTest {
    private static final Instant CREATED = Instant.ofEpochSecond(110);
    private static final Instant PUBLISHED = CREATED.plusSeconds(9);
    private static final UUID GENERATION = UUID.fromString("342f1c07-24d8-4d9c-8484-fce3dc7acd2e");

    private static MaterializationDeclarations.Definition definition(boolean dynamic) {
        return new MaterializationDeclarations.Definition(MaterializationId.parse("tenant-a/lake.raw.totals"),
                dynamic, new UUID(4, 2), "alice", dynamic ? Duration.ofMinutes(5) : Duration.ZERO,
                Optional.empty(), Optional.empty());
    }

    @Test
    void pendingDeclarationKeepsTheRequestedLagWithoutAdvertisingAReadableGeneration() {
        var pending = definition(true).status(0, false, CREATED, CREATED, Optional.empty());
        var all = MaterializationDeclarations.result(Optional.empty(), null, List.of(pending));
        assertThat(all.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("state")).isEqualTo("CREATING");
            assertThat(row.getString("target_lag")).isEqualTo("PT5M");
            assertThat(row.getString("schedule_state")).isEqualTo(ScheduleState.SUSPENDED.name());
            assertThat(row.getString("published_generation")).isNull();
            assertThat(row.getBoolean("published_readable")).isFalse();
        });
        assertThat(MaterializationDeclarations.result(Optional.of(true), null, List.of(pending)).rows()).isEmpty();
    }

    @Test
    void publicationIsVisibleAcrossSuspensionButCannotMasqueradeAsAnotherKindOrGeneration() {
        var selected = Optional.of(new MaterializationDeclarations.Generation(GENERATION, PUBLISHED));
        for (boolean suspended : List.of(false, true)) {
            var row = definition(false).status(3, suspended, CREATED, PUBLISHED.plusSeconds(2), selected);
            var show = MaterializationDeclarations.result(Optional.of(false), "lake.raw.%", List.of(row));
            assertThat(show.rows()).singleElement().satisfies(value -> {
                assertThat(value.getString("mv_name")).isEqualTo("lake.raw.totals");
                assertThat(value.getString("state")).isEqualTo(suspended ? "SUSPENDED" : "ACTIVE");
                assertThat(value.getString("published_generation")).isEqualTo(GENERATION.toString());
                assertThat(value.getString("published_at")).isEqualTo(PUBLISHED.toString());
                assertThat(value.getString("published_refresh_kind")).isEqualTo("FULL");
                assertThat(value.getString("published_table")).isEqualTo(
                        "lake.__pangrova_materializations.__pg_mat_342f1c0724d84d9c8484fce3dc7acd2e");
                assertThat(value.getBoolean("published_readable")).isTrue();
                assertThat(value.getString("source_freshness")).isEqualTo("NOT_OBSERVED");
                assertThat(value.getString("last_success_at")).isNull();
            });
            assertThat(MaterializationDeclarations.result(Optional.of(true), null, List.of(row)).rows()).isEmpty();
            assertThat(MaterializationDeclarations.result(Optional.of(false), "other%", List.of(row)).rows()).isEmpty();
            assertThatThrownBy(() -> new MaterializationDeclarations.Status(row.object(), row.schedule(),
                    Optional.of(new MaterializationDeclarations.Generation(new UUID(1, 2), PUBLISHED))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> definition(false).status(0, false, CREATED, PUBLISHED, selected))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> definition(false).status(2, false, CREATED, CREATED, selected))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
