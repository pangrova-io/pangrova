package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;

import java.nio.file.Path;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.coordinator.query.execution.dispatch.task.storage.ShowStorageProfilesTask;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.common.exception.BootstrapFailedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.policy.GroupRoleMapping;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.parser.api.ast.statement.ShowStorageProfilesStatement;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecurityBootstrapGrantsTest {
    @TempDir Path directory;

    @Test
    void droppedProfileRevokesReadGrantBeforeSameNameRecreation() throws Exception {
        try (var fixture = new ProfileGrantFixture(directory)) {
            var meta = fixture.meta;
            var reader = meta.authorization();
            var alice = user("alice", Set.of());
            assertThat(fixture.create("incoming", "old-bucket")).isTrue();
            var original = meta.profiles().getCurrentRevision("incoming").orElseThrow();
            meta.change("incoming", true);
            assertThatCode(() -> reader.checkCanReadStorageProfile(alice, "incoming"))
                    .doesNotThrowAnyException();
            assertThat(meta.profiles().unregister("incoming")).isTrue();
            assertThat(fixture.create("incoming", "new-bucket")).isTrue();
            assertThat(meta.profiles().getCurrentRevision("incoming").orElseThrow().incarnationId())
                    .isNotEqualTo(original.incarnationId());
            assertThatThrownBy(() -> reader.checkCanReadStorageProfile(alice, "incoming"))
                    .isInstanceOf(AuthorizationDeniedException.class);
        }
    }

    @Test
    void profileVisibilityReadsPersistentGrantsAndPropagatesAuthorityOutage() throws Exception {
        try (var fixture = new ProfileGrantFixture(directory)) {
            var meta = fixture.meta;
            var reader = meta.authorization();
            var registry = meta.profiles();
            assertThat(fixture.create("visible", "visible-bucket")).isTrue();
            assertThat(fixture.create("hidden", "hidden-bucket")).isTrue();
            meta.change(true, "STORAGE_PROFILE", "visible", "reader", "VIEW_STORAGE_PROFILE");
            var session = new QuerySession("profile-show", Map.of(), user("alice", Set.of()), "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var execution = new StatementExecutionContext(null, session.queryId(), session);
            var task = new ShowStorageProfilesTask(registry, reader);
            var show = new ShowStorageProfilesStatement();
            assertThatThrownBy(() -> new ShowStorageProfilesTask(registry, null).execute(show, execution))
                    .isInstanceOf(AccessDeniedException.class);
            var anonymous = new StatementExecutionContext(null, "anonymous", null);
            assertThatThrownBy(() -> task.execute(show, anonymous))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(task.execute(show, execution).rows())
                    .extracting(row -> row.getRaw("name")).containsExactly("visible");
            meta.change(false, "STORAGE_PROFILE", "visible", "reader", "VIEW_STORAGE_PROFILE");
            assertThat(task.execute(show, execution).rows()).isEmpty();
            meta.change(true, "STORAGE_PROFILE", "visible", "reader", "MANAGE_STORAGE_PROFILE");
            assertThat(task.execute(show, execution).rows())
                    .extracting(row -> row.getRaw("name")).containsExactly("visible");
            assertThatThrownBy(() -> reader
                    .checkCanReadStorageProfile(user("alice", Set.of()), "visible"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.change(true, "STORAGE_PROFILE", "visible", "reader", "READ_STORAGE_PROFILE");
            assertThatCode(() -> reader
                    .checkCanReadStorageProfile(user("alice", Set.of()), "visible"))
                    .doesNotThrowAnyException();
            assertThatThrownBy(() -> reader
                    .checkCanReadStorageProfile(user("alice", Set.of()), "hidden"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.change(false, "STORAGE_PROFILE", "visible", "reader", "READ_STORAGE_PROFILE");
            assertThatThrownBy(() -> reader
                    .checkCanReadStorageProfile(user("alice", Set.of()), "visible"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            meta.closeAuthority();
            assertThatThrownBy(() -> task.execute(show, execution))
                    .isInstanceOf(FileStorageException.class).hasMessageContaining("unavailable");
            assertThatThrownBy(() -> reader.checkCanReadStorageProfile(user("alice", Set.of()), "visible"))
                    .isInstanceOf(FileStorageException.class);
        }
    }

    @Test
    void directRolesAndExplicitGroupMappingsReadCurrentGrantsAcrossCoordinators() {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader"));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", "reader"));
        roles.mapGroupToRole(GroupRoleMapping.of("directory-analysts", "reader"));
        var grants = new MutableGrantStore();
        grants.addGrant(PrivilegeGrant.of("reader", Privilege.SELECT, "TABLE", "lake", "public", "facts", null));
        var first = new SecurityBootstrap(config(), () -> new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore())));
        var second = new SecurityBootstrap(config(), () -> new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore())));
        try {
            first.start();
            second.start();
            var direct = user("alice", Set.of());
            var mapped = user("bob", Set.of("directory-analysts"));
            assertThatCode(() -> first.accessControl().checkCanSelectFromTable(direct, "lake", "public", "facts"))
                    .doesNotThrowAnyException();
            assertThatCode(() -> second.accessControl().checkCanSelectFromTable(mapped, "lake", "public", "facts"))
                    .doesNotThrowAnyException();
            assertThatThrownBy(() -> second.accessControl().checkCanSelectFromTable(
                    user("mallory", Set.of("reader")), "lake", "public", "facts"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            grants.revokeGrants("reader", Privilege.SELECT, "lake", "public", "facts");
            assertThatThrownBy(() -> first.accessControl().checkCanSelectFromTable(direct, "lake", "public", "facts"))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> second.accessControl().checkCanSelectFromTable(mapped, "lake", "public", "facts"))
                    .isInstanceOf(AuthorizationDeniedException.class);
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    @Test
    void unavailableAuthorityPreventsStartupEvenOnAnEmptyRegistry() throws Exception {
        try (var fixture = new ProfileGrantFixture(directory)) {
            fixture.meta.closeAuthority();
            var bootstrap = new SecurityBootstrap(config(), () -> {
                var reader = fixture.meta.authorization();
                reader.checkCanViewStorageProfile(user("alice", Set.of()), "incoming");
                return reader;
            });
            assertThatThrownBy(bootstrap::start).isInstanceOf(BootstrapFailedException.class)
                    .hasCauseInstanceOf(FileStorageException.class);
            assertThat(bootstrap.isHealthy()).isFalse();
            assertThat(bootstrap.accessControl()).isNull();
        }
    }

    @Test
    void missingAuthorityFailsStartupAndClearsAuthentication() {
        var bootstrap = new SecurityBootstrap(config(), () -> null);
        assertThatThrownBy(bootstrap::start).isInstanceOf(BootstrapFailedException.class)
                .hasRootCauseMessage("accessControl");
        assertThat(bootstrap.isHealthy()).isFalse();
        assertThat(bootstrap.authenticationManager()).isNull();
        assertThat(bootstrap.accessControl()).isNull();
    }

    @Test
    void storeReadFailureCannotRetainAnEarlierGrant() throws Exception {
        try (var fixture = new ProfileGrantFixture(directory)) {
            var reader = fixture.meta.authorization();
            assertThat(fixture.create("incoming", "incoming-bucket")).isTrue();
            fixture.meta.change("incoming", true);
            var alice = user("alice", Set.of());
            reader.checkCanReadStorageProfile(alice, "incoming");
            fixture.meta.closeAuthority();
            assertThatThrownBy(() -> reader.checkCanReadStorageProfile(alice, "incoming"))
                    .isInstanceOf(FileStorageException.class);
        }
    }

    @Test
    void securityDisabledHasNoAuthority() {
        var bootstrap = new SecurityBootstrap(CoordinatorBootstrapConfig.withDefaults("unsecured", 0),
                () -> { throw new AssertionError("Disabled security requested grants"); });
        bootstrap.start();
        assertThat(bootstrap.accessControl()).isNull();
    }

    private static UserIdentity user(String principal, Set<String> groups) {
        return new UserIdentity(principal, groups, Map.of(), Instant.now());
    }

    private static CoordinatorBootstrapConfig config() {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig("secured", 0, 30_000, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                CoordinatorBootstrapConfig.SecurityConfig.noop(), null);
    }
}
