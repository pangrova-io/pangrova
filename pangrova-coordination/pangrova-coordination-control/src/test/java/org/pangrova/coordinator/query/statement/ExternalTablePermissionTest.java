package org.pangrova.coordinator.query.statement;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.execution.dispatch.PermissionChecker;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.ExternalTableStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;

import static org.pangrova.coordinator.testinfra.CoordinatorRoleFixtures.mappedRoles;
import static org.assertj.core.api.Assertions.assertThatCode;

class ExternalTablePermissionTest {
    @Test
    void externalRegistrationAndReferenceRetirementUseEstablishedTableDdlGrants() {
        var table = Identifier.of("cat", "sch", "tbl");
        var register = new ExternalTableStatement.Register(table, "s3://fixture-bucket/external", 7);
        var unregister = new ExternalTableStatement.Unregister(table);
        var session = new QuerySession("q-perm", Map.of(),
                new UserIdentity("test-user", Set.of("role1"), Map.of(), Instant.now()),
                "tenant", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatCode(() -> PermissionChecker.check(register, session, authority(Privilege.CREATE_TABLE)))
                .doesNotThrowAnyException();
        assertThatCode(() -> PermissionChecker.check(unregister, session, authority(Privilege.ALTER)))
                .doesNotThrowAnyException();
    }

    private static DynamicRbacAccessControl authority(Privilege privilege) {
        var grant = PrivilegeGrant.of("role1", privilege, "TABLE", "cat", "sch", "tbl", null);
        return new DynamicRbacAccessControl(new StaticGrantStore(List.of(grant)), mappedRoles(Map.of("role1", "role1")),
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
    }
}
