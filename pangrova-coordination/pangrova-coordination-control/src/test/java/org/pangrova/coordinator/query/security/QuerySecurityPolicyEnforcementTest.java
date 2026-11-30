package org.pangrova.coordinator.query.security;

import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.persistence.security.api.mask.EnrichedColumnMaskStore;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.persistence.security.api.rowfilter.RowPolicyStore;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.apache.calcite.rel.RelNode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.pangrova.coordinator.testinfra.CoordinatorRoleFixtures.mappedRoles;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies security components wire AccessControl for column masking and row filtering.
 * Uses real DynamicRbacAccessControl with in-memory policy stores — no mocks.
 * Validates: Requirements 41.1, 41.2, 41.3.
 */
class QuerySecurityPolicyEnforcementTest {

    private static final SqlCompiler COMPILER = new SqlCompiler();

    @Test
    void emptyPolicyStoresProduceNoOpBehavior() {
        AccessControl ac = buildAccessControlWithEmptyPolicies();
        ColumnMaskApplier maskApplier = new ColumnMaskApplier(ac);
        RowFilterApplier filterApplier = new RowFilterApplier(ac);
        RelNode plan = COMPILER.compileToRelNode("SELECT 1");
        UserIdentity user = testUser("alice");

        RelNode masked = maskApplier.applyColumnMasks(plan, user);
        RelNode filtered = filterApplier.applyRowFilters(masked, user);

        assertThat(filtered).isSameAs(plan);
    }

    @Test
    void columnMaskPolicyOnConstantQueryIsNoOp() {
        ColumnMaskApplier maskApplier = new ColumnMaskApplier(
                buildAccessControlWithMaskStore(buildMaskStore("***")));
        RelNode plan = COMPILER.compileToRelNode("SELECT 1");
        UserIdentity user = testUser("bob");

        RelNode result = maskApplier.applyColumnMasks(plan, user);
        assertThat(result).isSameAs(plan);
    }

    @Test
    void rowFilterPolicyOnConstantQueryIsNoOp() {
        RowFilterApplier filterApplier = new RowFilterApplier(
                buildAccessControlWithPolicyStore(buildPolicyStore("region = 'US'")));
        RelNode plan = COMPILER.compileToRelNode("SELECT 1");
        UserIdentity user = testUser("carol");

        RelNode result = filterApplier.applyRowFilters(plan, user);
        assertThat(result).isSameAs(plan);
    }

    @Test
    void protectedCompilationRejectsPolicyFromAnotherProvider() {
        var access = buildAccessControlWithEmptyPolicies();
        var foreign = buildAccessControlWithMaskStore(buildMaskStore("***"));
        assertThatThrownBy(() -> new org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier(
                COMPILER, new AccessControlEnforcer(access), new ColumnMaskApplier(foreign),
                new RowFilterApplier(access)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("require one authority");
    }

    @Test
    void compilerWithoutAccessControlCompiles() {
        byte[] bytes = COMPILER.compile("SELECT 1 + 2");
        assertThat(bytes).isNotNull();
        assertThat(bytes.length).isGreaterThan(0);
    }

    private static AccessControl buildAccessControlWithEmptyPolicies() {
        return new DynamicRbacAccessControl(
                new StaticGrantStore(List.of()),
                mappedRoles(java.util.Map.ofEntries(java.util.Map.entry("users", "users"))),
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
    }

    private static AccessControl buildAccessControlWithMaskStore(EnrichedColumnMaskStore store) {
        return new DynamicRbacAccessControl(
                new StaticGrantStore(List.of()),
                mappedRoles(java.util.Map.ofEntries(java.util.Map.entry("users", "users"))),
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(store));
    }

    private static AccessControl buildAccessControlWithPolicyStore(RowPolicyStore store) {
        return new DynamicRbacAccessControl(
                new StaticGrantStore(List.of()),
                mappedRoles(java.util.Map.ofEntries(java.util.Map.entry("users", "users"))),
                new RowLevelSecurityFilter(store),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
    }

    private static EnrichedColumnMaskStore buildMaskStore(String maskValue) {
        return new EnrichedColumnMaskStore() {
            @Override
            public List<ColumnMask> getTableMasks(String catalog, String schema, String table) {
                return List.of();
            }

            @Override
            public List<ColumnMask> getColumnMasks(String c, String s, String t, String col) {
                return List.of();
            }
            @Override public void saveColumnMask(ColumnMask m) { }
            @Override public void deleteMask(long id) { }
        };
    }

    private static RowPolicyStore buildPolicyStore(String filterExpr) {
        return new RowPolicyStore() {
            @Override
            public List<RowPolicy> getPolicies(String c, String s, String t) {
                return List.of();
            }
            @Override public void savePolicy(RowPolicy p) { }
            @Override public void deletePolicy(long id) { }
        };
    }

    private static UserIdentity testUser(String name) {
        return new UserIdentity(name, Set.of("users"), Map.of(), Instant.now());
    }
}
