package org.pangrova.testing.integration.e2e.security;

import org.junit.jupiter.api.Test;
import org.pangrova.query.lifecycle.TenantAdmissionPort;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A committed membership change is observed by the same tenant admission port used for queries. */
class TenantMembershipSqlE2ETest extends SqlE2ETestBase {
    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal("iceberg_catalog", "default", icebergWarehouse().toString()));
    }

    @Test
    void signedMembershipChangesDoNotModifyActiveTenantLimits() throws Exception {
        var authority = fileAuthorityFixture();
        var admission = authority.tenantAdmission();
        String principal = "newcomer" + UUID.randomUUID().toString().replace("-", "");
        var user = new UserIdentity(principal, Set.of(), Map.of("tenant_id", e2eTenantId()), Instant.now());
        var usage = new TenantAdmissionPort.LocalUsage(0, 0);
        var prior = admission.resolveTenant(e2eUserIdentity(), ignored -> usage);
        assertThatThrownBy(() -> admission.resolveTenant(user, ignored -> usage))
                .isInstanceOf(AuthorizationDeniedException.class);
        authority.change(true, "TENANT", principal, "file-sql-user", "MEMBER");
        try {
            var member = admission.resolveTenant(user, ignored -> usage);
            assertThat(member.tenantId()).isEqualTo(prior.tenantId());
            assertThat(member.maxConcurrentQueries()).isEqualTo(prior.maxConcurrentQueries());
            member.requireQuota();
        } finally {
            authority.change(false, "TENANT", principal, "file-sql-user", "MEMBER");
        }
        assertThatThrownBy(() -> admission.resolveTenant(user, ignored -> usage))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(admission.resolveTenant(e2eUserIdentity(), ignored -> usage).maxConcurrentQueries())
                .isEqualTo(prior.maxConcurrentQueries());
    }
}
