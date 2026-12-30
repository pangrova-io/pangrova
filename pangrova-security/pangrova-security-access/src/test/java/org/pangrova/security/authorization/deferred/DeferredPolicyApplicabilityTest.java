package org.pangrova.security.authorization.deferred;

import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.api.policy.GroupRoleMapping;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.ArrayList;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Group-role policies cannot disappear when a persisted subject loses its group context. */
class DeferredPolicyApplicabilityTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "default", "orders");
    private final InMemoryRoleStore roles = new InMemoryRoleStore();
    private final List<RowPolicy> rows = new ArrayList<>();
    private final InMemoryEnrichedColumnMaskStore masks = new InMemoryEnrichedColumnMaskStore();
    private final StaticGrantStore grants = new StaticGrantStore(List.of(Privilege.SELECT, Privilege.ALTER).stream()
            .map(privilege -> PrivilegeGrant.of("reader", privilege, "TABLE", "lake", "default", "orders", null))
            .toList());
    private DynamicRbacAccessControl access;

    @BeforeEach
    void setup() {
        roles.createRole(Role.of("reader"));
        roles.createRole(Role.of("restricted"));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", "reader"));
        roles.mapGroupToRole(GroupRoleMapping.of("private-group", "restricted"));
        access = new DynamicRbacAccessControl(grants, roles,
                (user, effective, catalog, schema, table) ->
                        RowLevelSecurityFilter.renderPolicies(user, effective, rows),
                new ColumnMaskingProcessor(masks));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rawReplayRejectsUnknownApplicabilityAndTransformedReplayUsesProvenDirectRoles(boolean rowPolicy)
            throws Exception {
        var raw = DeferredAuthorizationScope.raw(TABLE, Set.of("email"), TABLE);
        requireCurrent(raw);
        if (rowPolicy) {
            rows.add(new RowPolicy(0, "private_rows", "lake", "default", "orders",
                    "email IS NOT NULL", List.of("restricted"), true, 1, null));
        } else {
            masks.saveColumnMask(new ColumnMask(0, "private_email", "lake", "default", "orders", "email",
                    "NULL", List.of("restricted"), List.of(), true, null));
        }
        var authenticated = new UserIdentity("alice", Set.of("private-group"), Map.of(), Instant.now());
        var filter = access.getRowFilter(authenticated, "lake", "default", "orders");
        var mask = access.getColumnMasks(authenticated, "lake", "default", "orders").mask("email");
        assertThat(rowPolicy ? filter : mask).isPresent();
        var transformed = new DeferredAuthorizationScope(List.of(
                new DeferredAuthorizationScope.TablePermission(TABLE, Set.of("email"), Privilege.SELECT,
                        AuthorizedReadMode.SECURITY_TRANSFORMED,
                        new DeferredAuthorizationScope.PolicySnapshot(filter, Map.of("email", mask))),
                new DeferredAuthorizationScope.TablePermission(TABLE, Set.of(), Privilege.ALTER,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.empty());

        assertThatThrownBy(() -> requireCurrent(raw)).isInstanceOf(AuthorizationDeniedException.class)
                .hasMessageContaining("role applicability");
        assertThatThrownBy(() -> requireCurrent(transformed)).isInstanceOf(AuthorizationDeniedException.class)
                .hasMessageContaining("role applicability");

        roles.grantRoleToUser(UserRoleAssignment.of("alice", "restricted"));
        requireCurrent(transformed);
        assertThatThrownBy(() -> requireCurrent(raw)).isInstanceOf(AuthorizationDeniedException.class)
                .hasMessageContaining("Raw artifact reads");
        roles.revokeRoleFromUser("alice", "restricted");
        assertThatThrownBy(() -> requireCurrent(transformed)).isInstanceOf(AuthorizationDeniedException.class)
                .hasMessageContaining("role applicability");
    }

    private record PolicyView(Set<String> direct, List<PrivilegeGrant> grants,
                              List<RowPolicy> rows, List<ColumnMask> masks) {}

    private void requireCurrent(DeferredAuthorizationScope scope) {
        var direct = Set.copyOf(roles.rolesForUser("alice"));
        var snapshot = new PolicyView(direct, grants.listGrantsForRoles(direct), List.copyOf(rows),
                masks.getTableMasks("lake", "default", "orders"));
        new DeferredAuthorization<PolicyView, RuntimeException>(
                view -> assertThat(view).isSameAs(snapshot),
                (view, principal) -> {
                    assertThat(principal).isEqualTo("alice");
                    return view.direct();
                }, (view, current) -> view.grants())
                .requireCurrent(snapshot, "alice", scope, (view, principal, current, permission) ->
                        DeferredPolicyReader.render(principal, current, permission, view::rows, view::masks));
    }
}
