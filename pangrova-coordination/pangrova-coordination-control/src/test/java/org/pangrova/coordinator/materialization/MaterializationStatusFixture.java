package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.parser.api.ast.statement.ShowMaterializationsStatement;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The actual status query/authorization/typed row path over independent PostgreSQL connections. */
final class MaterializationStatusFixture {

    private MaterializationStatusFixture() { }

    static void creating(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            MaterializationObject header, DynamicRbacAccessControl access) {
        SuspendedPublicationFixture.grantLogical(fixture, header.definer().name(), header.id().name().parts());
        var repository = new JdbcMaterializationRepository(fixture.db());
        var pause = AtomicPauseFixture.command(header, SchedulePauseAction.SUSPEND);
        assertThatThrownBy(() -> repository.controlSchedule(pause)).isInstanceOf(MaterializationException.class);
        assertThat(repository.findCommand(header.id().tenant(), pause.commandId())).isEmpty();
        assertThat(repository.claimDueSchedule("unpublished", Duration.ofMinutes(1))).isEmpty();
        var reader = new MaterializationStatusReader(repository, access);
        var ctx = context(fixture);
        var all = new KernelMaterializationObservabilityService(repository, access)
                .listObjects(new ShowMaterializationsStatement(), ctx);
        assertThat(all.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("name")).isEqualTo(header.id().name().toString());
            assertThat(row.getString("state")).isEqualTo(ObjectState.CREATING.stateName());
            assertThat(row.getString("requested_refresh_mode")).isEqualTo("INCREMENTAL");
            assertThat(row.getString("requested_incremental_strategy")).isEqualTo("AFFECTED_KEY");
            assertThat(row.getString("effective_refresh_kind")).isNull();
            assertThat(row.getString("published_generation")).isNull();
            assertThat(row.getBoolean("published_readable")).isFalse();
        });
        var empty = reader.published(ctx, header.kind(), Optional.empty());
        assertThat(empty.rows()).isEmpty();
        assertThat(empty.columnTypes()).containsEntry("active_attempt_base_object_revision", PangrovaType.BIGINT)
                .containsEntry("published_definition_revision", PangrovaType.BIGINT)
                .containsEntry("active_attempt_matches_current_revision", PangrovaType.BOOLEAN);
        assertThat(all.columnNames()).doesNotContain("refresh_mode", "revision");
    }

    static void initial(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation head,
            DynamicRbacAccessControl access) {
        var repository = new JdbcMaterializationRepository(fixture.db());
        var reader = new MaterializationStatusReader(repository, access);
        var header = repository.findObject(head.object()).orElseThrow();
        var ctx = context(fixture);
        TypedRow row = describe(fixture, access, reader, ctx, header);
        assertThat(row.getString("requested_refresh_mode")).isEqualTo("INCREMENTAL");
        assertThat(row.getString("requested_incremental_strategy")).isEqualTo("AFFECTED_KEY");
        assertThat(row.getString("effective_refresh_kind")).isNull();
        assertThat(row.getString("published_refresh_kind")).isEqualTo("FULL");
        assertThat(row.getString("published_generation")).isEqualTo(head.id().value().toString());
        assertThat(row.getLong("published_definition_revision")).isEqualTo(1L);

        var catalog = new JdbcMaterializationCatalog(fixture.db());
        long epoch = catalog.registryEpoch(head.object().tenant());
        var schedule = repository.findSchedule(head.object()).orElseThrow();
        repository.updateSchedule(schedule.changeTargetLag(new TargetLag(Duration.ofMinutes(15)), Instant.now()),
                schedule.version());
        assertThat(catalog.registryEpoch(head.object().tenant())).isEqualTo(epoch);
        TypedRow fresh = describe(fixture, access, reader, ctx, header);
        assertThat(fresh.getLong("schedule_version")).isEqualTo(schedule.version() + 1);
        assertThat(fresh.getString("target_lag")).isEqualTo("PT15M");
        assertThat(fresh.getLong("object_revision")).isEqualTo(row.getLong("object_revision"));
        assertThat(fresh.getString("published_generation")).isEqualTo(row.getString("published_generation"));
    }

    static void pending(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation head,
            DynamicRbacAccessControl access, Optional<AttemptId> attempt, boolean matches) {
        var repository = new JdbcMaterializationRepository(fixture.db());
        var header = repository.findObject(head.object()).orElseThrow();
        var reader = new MaterializationStatusReader(repository, access);
        var row = describe(fixture, access, reader, context(fixture), header);
        assertThat(row.getString("requested_refresh_mode")).isEqualTo(RefreshMode.FULL.name());
        assertThat(row.getString("requested_incremental_strategy")).isNull();
        assertThat(row.getLong("definition_revision")).isEqualTo(2L);
        assertThat(row.getLong("published_definition_revision")).isEqualTo(head.definitionRevision());
        assertThat(row.getString("published_generation")).isEqualTo(head.id().value().toString());
        if (attempt.isPresent()) {
            assertThat(row.getString("active_attempt_id")).isEqualTo(attempt.orElseThrow().value().toString());
            assertThat(row.getString("active_attempt_state")).isEqualTo("COMMITTED");
            assertThat(row.getString("effective_refresh_kind")).isEqualTo("FULL");
            assertThat(row.getLong("active_attempt_definition_revision")).isEqualTo(2L);
            assertThat(row.getBoolean("active_attempt_matches_current_revision")).isEqualTo(matches);
            long baseRevision = row.getLong("active_attempt_base_object_revision");
            assertThat(baseRevision).isEqualTo(repository.findAttempt(attempt.orElseThrow()).orElseThrow()
                    .baseObjectRevision());
            assertThat(baseRevision == header.revision()).isEqualTo(matches);
        } else {
            assertThat(row.getString("effective_refresh_kind")).isNull();
            assertThat(row.getBoolean("active_attempt_matches_current_revision")).isNull();
        }
    }

    static void publicationSnapshot(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation old,
            Generation next, AttemptId attempt, Runnable publish) {
        var reader = new JdbcMaterializationRepository(fixture.db());
        var first = new CountDownLatch(1);
        var committed = new CountDownLatch(1);
        CompletableFuture<Void> observation = CompletableFuture.runAsync(() -> {
            var initial = reader.findStatus(old.object()).orElseThrow();
            assertThat(initial.published().orElseThrow().generation()).isEqualTo(old.id());
            assertThat(initial.activeRefresh().orElseThrow().id()).isEqualTo(attempt);
            first.countDown();
            do {
                var status = reader.findStatus(old.object()).orElseThrow();
                if (status.published().orElseThrow().generation().equals(old.id())) {
                    assertThat(status.activeRefresh().orElseThrow().id()).isEqualTo(attempt);
                } else {
                    assertThat(status.published().orElseThrow().generation()).isEqualTo(next.id());
                    assertThat(status.activeRefresh()).isEmpty();
                }
            } while (committed.getCount() != 0);
            var latest = reader.findStatus(old.object()).orElseThrow();
            assertThat(latest.published().orElseThrow().generation()).isEqualTo(next.id());
            assertThat(latest.activeRefresh()).isEmpty();
        });
        try {
            assertThat(first.await(10, TimeUnit.SECONDS)).isTrue();
            publish.run();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        } finally {
            committed.countDown();
        }
        observation.join();
    }

    static void suspendedView(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation head,
            DynamicRbacAccessControl access, boolean suspended) {
        var repository = new JdbcMaterializationRepository(fixture.db());
        var reader = new MaterializationStatusReader(repository, access);
        var header = repository.findObject(head.object()).orElseThrow();
        var ctx = context(fixture);
        TypedRow row = describe(fixture, access, reader, ctx, header);
        assertThat(row.getString("state")).isEqualTo(suspended ? "SUSPENDED" : "ACTIVE");
        assertThat(row.getString("schedule_state")).isEqualTo(suspended ? "SUSPENDED" : "ACTIVE");
        assertThat(row.getBoolean("published_readable")).isTrue();
        assertThat(row.getString("published_generation")).isEqualTo(head.id().value().toString());
        if (header.kind() == MaterializationKind.MATERIALIZED_VIEW) {
            assertThat(reader.published(ctx, header.kind(), Optional.of("lake.raw.%")).rows()).hasSize(1);
            assertThat(reader.published(ctx, header.kind(), Optional.of("unrelated%")).rows()).isEmpty();
        }
    }

    private static StatementExecutionContext context(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture) {
        return new StatementExecutionContext(null, fixture.actor().queryId(), fixture.actor());
    }

    private static TypedRow describe(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            DynamicRbacAccessControl access, MaterializationStatusReader reader, StatementExecutionContext context,
            MaterializationObject header) {
        var shown = reader.published(context, header.kind(), Optional.empty());
        var described = reader.describe(context, header.kind(), header.id(), () -> new CoordinatorMaterializationPlanner(
                fixture.compiler(context.session()), context.session(), fixture.registry(),
                new JdbcMaterializationCatalog(fixture.db()), header.id().tenant(), access));
        assertThat(shown.columnNames()).containsExactlyElementsOf(described.columnNames());
        assertThat(shown.columnTypes()).isEqualTo(described.columnTypes());
        assertThat(shown.rows()).hasSize(1);
        assertThat(shown.rows().get(0).getString("source_freshness")).isEqualTo("NOT_OBSERVED");
        assertThat(described.rows()).hasSize(1);
        return described.rows().get(0);
    }
}
