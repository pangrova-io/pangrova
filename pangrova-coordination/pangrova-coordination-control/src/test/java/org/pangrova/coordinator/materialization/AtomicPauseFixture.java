package org.pangrova.coordinator.materialization;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL command transaction, independent coordinators and failure-after-mutation oracle. */
final class AtomicPauseFixture {

    private AtomicPauseFixture() { }

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture, Generation published)
            throws SQLException {
        var left = new JdbcMaterializationRepository(fixture.db());
        var right = new JdbcMaterializationRepository(fixture.db());
        var active = left.findStatus(published.object()).orElseThrow();
        var object = active.object();
        var pause = command(object, SchedulingPauseCommand.Action.SUSPEND);
        var resume = command(object, SchedulingPauseCommand.Action.RESUME);
        left.updateSchedule(active.schedule().defer(Instant.now().minusSeconds(1)), active.schedule().version());
        var claimed = left.claimDueSchedule("previous-scheduler", Duration.ofMinutes(1)).orElseThrow();
        assertThat(claimed.object()).isEqualTo(published.object());

        var beforeFault = right.findStatus(published.object()).orElseThrow();
        var fault = new JdbcMaterializationRepository(JdbcMutationFault.afterMutation(fixture.db(),
                "UPDATE materialization.schedules ", new SQLException("pause schedule failure"), null));
        assertThatThrownBy(() -> fault.controlSchedule(pause)).isInstanceOf(MaterializationException.class);
        assertThat(right.findStatus(published.object())).contains(beforeFault);
        assertThat(right.findCommand(published.object().tenant(), pause.commandId())).isEmpty();

        left.controlSchedule(pause);
        var paused = right.findStatus(published.object()).orElseThrow();
        assertThat(paused.object().state()).isEqualTo(ObjectState.SUSPENDED);
        assertThat(paused.schedule().state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(paused.schedule().lease()).isEmpty();
        assertThat(right.claimDueSchedule("later-scheduler", Duration.ofMinutes(1))).isEmpty();
        var immutableReceipt = right.findCommand(published.object().tenant(), pause.commandId()).orElseThrow();

        left.controlSchedule(pause);
        assertThat(right.findStatus(published.object())).contains(paused);
        right.controlSchedule(resume);
        var resumed = left.findStatus(published.object()).orElseThrow();
        assertThat(resumed.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(resumed.schedule().state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(resumed.published().orElseThrow().generation()).isEqualTo(published.id());

        // Old explicit pause is a receipt replay, not a new scheduling operation.
        left.controlSchedule(pause);
        assertThat(right.findStatus(published.object())).contains(resumed);
        assertThat(right.findCommand(published.object().tenant(), pause.commandId())).contains(immutableReceipt);
        var differentIntent = new SchedulingPauseCommand(object.id(), object.incarnation(),
                SchedulingPauseCommand.Action.RESUME, pause.requester(), pause.commandId());
        assertThatThrownBy(() -> right.controlSchedule(differentIntent))
                .isInstanceOfSatisfying(MaterializationException.class,
                        failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.MATERIALIZATION_REQUEST_REJECTED));
        assertThat(left.findStatus(published.object())).contains(resumed);

        tenantEpochOrder(fixture, left, published, object);
        left.controlSchedule(command(object, SchedulingPauseCommand.Action.RESUME));
        simultaneous(left, right, published, object);
        var after = left.findStatus(published.object()).orElseThrow();
        left.controlSchedule(command(after.object(), SchedulingPauseCommand.Action.RESUME));
        var finalStatus = right.findStatus(published.object()).orElseThrow();
        assertThat(finalStatus.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(finalStatus.schedule().state()).isEqualTo(ScheduleState.ACTIVE);
        assertThat(finalStatus.published().orElseThrow().generation()).isEqualTo(published.id());

        // Automatic scheduler suspension does not implicitly hide a readable publication.
        right.updateSchedule(finalStatus.schedule().suspend(), finalStatus.schedule().version());
        var autoPaused = left.findStatus(published.object()).orElseThrow();
        assertThat(autoPaused.object().state()).isEqualTo(ObjectState.ACTIVE);
        assertThat(autoPaused.schedule().state()).isEqualTo(ScheduleState.SUSPENDED);
        left.controlSchedule(command(autoPaused.object(), SchedulingPauseCommand.Action.RESUME));
        assertThat(right.findStatus(published.object()).orElseThrow().object().revision())
                .isEqualTo(autoPaused.object().revision());
    }

    private static void tenantEpochOrder(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            JdbcMaterializationRepository repository, Generation published, MaterializationObject object) throws SQLException {
        try (Connection publication = fixture.db().getConnection()) {
            publication.setAutoCommit(false);
            try (var statement = publication.createStatement()) {
                statement.execute("SET LOCAL lock_timeout='5s'");
            }
            try (var statement = publication.prepareStatement(
                    "SELECT epoch FROM materialization.registry_epochs WHERE tenant_id=? FOR UPDATE")) {
                statement.setString(1, object.id().tenant().value());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            // The other coordinator takes the object before waiting on the publication epoch.
            var operation = CompletableFuture.runAsync(
                    () -> repository.controlSchedule(command(object, SchedulingPauseCommand.Action.SUSPEND)));
            awaitHeaderLocked(fixture, object);
            // This is the existing publication order for advancing a dependent schedule.
            try (var statement = publication.prepareStatement(
                    "SELECT version FROM materialization.schedules WHERE tenant_id=? AND object_name=? FOR UPDATE")) {
                statement.setString(1, object.id().tenant().value());
                statement.setString(2, object.id().name().toString());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                }
            }
            publication.commit();
            operation.orTimeout(10, TimeUnit.SECONDS).join();
        }
        var status = repository.findStatus(published.object()).orElseThrow();
        assertThat(status.object().state()).isEqualTo(ObjectState.SUSPENDED);
        assertThat(status.schedule().state()).isEqualTo(ScheduleState.SUSPENDED);
    }

    private static void awaitHeaderLocked(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            MaterializationObject object) throws SQLException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            try (Connection probe = fixture.db().getConnection()) {
                probe.setAutoCommit(false);
                try (var statement = probe.prepareStatement(
                        "SELECT revision FROM materialization.objects WHERE tenant_id=? AND object_name=? FOR UPDATE NOWAIT")) {
                    statement.setString(1, object.id().tenant().value());
                    statement.setString(2, object.id().name().toString());
                    try (var rows = statement.executeQuery()) {
                        assertThat(rows.next()).isTrue();
                    }
                } catch (SQLException locked) {
                    if (!"55P03".equals(locked.getSQLState())) throw locked;
                    return;
                } finally {
                    probe.rollback();
                }
            }
        }
        throw new AssertionError("expected scheduling command to lock the object header");
    }

    private static void simultaneous(JdbcMaterializationRepository left, JdbcMaterializationRepository right,
            Generation published, MaterializationObject object) {
        var ready = new CountDownLatch(1);
        var pause = command(object, SchedulingPauseCommand.Action.SUSPEND);
        var resume = command(object, SchedulingPauseCommand.Action.RESUME);
        CompletableFuture<Void> suspending = CompletableFuture.runAsync(() -> {
            await(ready);
            left.controlSchedule(pause);
        });
        CompletableFuture<Void> resuming = CompletableFuture.runAsync(() -> {
            await(ready);
            right.controlSchedule(resume);
        });
        ready.countDown();
        do {
            var status = left.findStatus(published.object()).orElseThrow();
            assertThat(status.object().state().name()).isEqualTo(status.schedule().state().name());
            assertThat(status.published().orElseThrow().generation()).isEqualTo(published.id());
        } while (!suspending.isDone() || !resuming.isDone());
        CompletableFuture.allOf(suspending, resuming).join();
        assertThat(left.findCommand(published.object().tenant(), pause.commandId())).isPresent();
        assertThat(left.findCommand(published.object().tenant(), resume.commandId())).isPresent();
    }

    private static void await(CountDownLatch ready) {
        try {
            ready.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    static SchedulingPauseCommand command(MaterializationObject object, SchedulingPauseCommand.Action action) {
        return new SchedulingPauseCommand(object.id(), object.incarnation(), action, object.definer(),
                CommandId.random());
    }
}
