package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.enums.SchedulePauseAction;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.materialization.extension.MaterializationExtensionRegistry;
import org.pangrova.materialization.usecase.KernelPorts;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.materialization.usecase.SetTargetLag;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationCatalog;
import org.pangrova.persistence.materialization.postgresql.JdbcMaterializationRepository;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.postgres.JdbcMutationFault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises statement control against two database clients and a genuinely published generation. */
final class TargetLagCommandAcceptance {
    private TargetLagCommandAcceptance() {}

    static void verify(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            Generation published, DynamicRbacAccessControl access) throws SQLException {
        var db = fixture.db();
        var repo = new JdbcMaterializationRepository(db);
        var object = published.object();
        var header = repo.findObject(object).orElseThrow();
        var actor = header.definer();
        var parts = object.name().parts();
        var role = "schedule-" + UUID.randomUUID();
        var roles = new JdbcRoleStore(db);
        roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of(actor.name(), role));
        new JdbcGrantStore(db).addGrant(PrivilegeGrant.of(role, Privilege.ALTER, "TABLE",
                parts.get(0), parts.get(1), parts.get(2), null));

        var left = controller(fixture, db, access);
        var right = controller(fixture, db, access);
        var catalog = new JdbcMaterializationCatalog(db);
        var epoch = catalog.registryEpoch(object.tenant());
        var generation = catalog.findPublished(object).orElseThrow();
        var schedule = repo.findSchedule(object).orElseThrow();
        repo.updateSchedule(schedule.defer(Instant.now().minusSeconds(1)), schedule.version());
        var claim = repo.claimDueSchedule("original-scheduler", Duration.ofMinutes(3)).orElseThrow();
        assertThat(claim.object()).isEqualTo(object);
        var leased = repo.findSchedule(object).orElseThrow();
        var noChange = new SetTargetLag(object, actor, leased.targetLag().orElseThrow(), CommandId.random());
        left.setTargetLag(noChange);
        assertThat(repo.findSchedule(object)).contains(leased);
        assertThat(repo.findCommand(object.tenant(), noChange.commandId())).isPresent();
        assertThat(audits(db, noChange)).isZero();

        var change = new SetTargetLag(object, actor, new TargetLag(Duration.ofSeconds(13)), CommandId.random());
        var failing = controller(fixture, JdbcMutationFault.afterMutation(db,
                "UPDATE materialization.schedules SET", new SQLException("injected target lag rollback"), null), access);
        assertThatThrownBy(() -> failing.setTargetLag(change)).hasRootCauseMessage("injected target lag rollback");
        assertThat(repo.findCommand(object.tenant(), change.commandId())).isEmpty();
        assertThat(repo.findSchedule(object)).contains(leased);
        assertThat(audits(db, change)).isZero();

        var start = new CompletableFuture<Void>();
        var one = start.thenRunAsync(() -> left.setTargetLag(change));
        var two = start.thenRunAsync(() -> right.setTargetLag(change));
        start.complete(null);
        CompletableFuture.allOf(one, two).orTimeout(15, TimeUnit.SECONDS).join();
        var changed = repo.findSchedule(object).orElseThrow();
        assertThat(changed.version()).isEqualTo(leased.version() + 1);
        assertThat(changed.lease()).isEmpty();
        assertThat(changed.targetLag()).contains(change.targetLag());
        assertThat(repo.settleScheduleClaim(claim, new ScheduleSettlement.Success())).isFalse();
        var receipt = repo.findCommand(object.tenant(), change.commandId()).orElseThrow();
        assertThat(audits(db, change)).isOne();
        assertThat(repo.findObject(object)).contains(header);
        assertThat(catalog.registryEpoch(object.tenant())).isEqualTo(epoch);
        assertThat(catalog.findPublished(object)).contains(generation);

        var pause = AtomicPauseFixture.command(header, SchedulePauseAction.SUSPEND);
        repo.controlSchedule(pause);
        var paused = repo.findStatus(object).orElseThrow();
        var later = new SetTargetLag(object, actor, new TargetLag(Duration.ofMillis(17001)), CommandId.random());
        right.setTargetLag(later);
        var finalSchedule = repo.findSchedule(object).orElseThrow();
        assertThat(finalSchedule.state()).isEqualTo(ScheduleState.SUSPENDED);
        assertThat(finalSchedule.nextDueAt()).isEmpty();
        assertThat(finalSchedule.targetLag()).contains(later.targetLag());
        assertThat(repo.findObject(object)).contains(paused.object());
        assertThat(catalog.findPublished(object).orElseThrow().generation()).isEqualTo(published.id());
        left.setTargetLag(change);
        assertThat(repo.findSchedule(object)).contains(finalSchedule);
        assertThat(repo.findCommand(object.tenant(), change.commandId())).contains(receipt);
        assertThat(audits(db, change)).isOne();
        assertThatThrownBy(() -> left.setTargetLag(new SetTargetLag(object, actor, later.targetLag(), change.commandId())))
                .isInstanceOf(MaterializationException.class);
        assertThatThrownBy(() -> left.setTargetLag(new SetTargetLag(object, actor, later.targetLag(), pause.commandId())))
                .isInstanceOf(MaterializationException.class);
        assertThat(repo.findSchedule(object)).contains(finalSchedule);
    }

    private static int audits(DataSource db, SetTargetLag command) throws SQLException {
        try (var connection = db.getConnection();
                var query = connection.prepareStatement("SELECT count(*) FROM materialization.events "
                        + "WHERE tenant_id=? AND object_name=? AND command_id=? AND event_type='OBJECT_ALTERED'")) {
            query.setString(1, command.object().tenant().value());
            query.setString(2, command.object().name().toString());
            query.setString(3, command.commandId().value());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getInt(1);
            }
        }
    }

    private static MaterializationService controller(AffectedKeyInsertReadFenceIntegrationTest.Fixture fixture,
            DataSource db, DynamicRbacAccessControl access) {
        var catalog = new JdbcMaterializationCatalog(db);
        var planner = new CoordinatorMaterializationPlanner(fixture.compiler(fixture.actor()), fixture.actor(),
                fixture.registry(), catalog, new org.pangrova.materialization.api.domain.TenantId(fixture.actor().tenantId()), access);
        return new MaterializationService(new KernelPorts(new JdbcMaterializationRepository(db), catalog, planner,
                request -> { throw new AssertionError("schedule control cannot execute a refresh"); },
                new CoordinatorSourceSnapshotPinner(fixture.registry()),
                new CoordinatorMaterializationAuthorizer(fixture.actor(), access),
                (id, duration) -> { throw new AssertionError("schedule control cannot issue an execution lease"); },
                (fence, now) -> { throw new AssertionError("schedule control cannot validate an execution"); },
                verification -> { throw new AssertionError("schedule control cannot publish a generation"); },
                MaterializationExtensionRegistry.discover(TargetLagCommandAcceptance.class.getClassLoader()),
                new UuidIdGenerator(), new CoordinatorClock()));
    }
}
