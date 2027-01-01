package org.pangrova.testing.integration.e2e.security;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Native connector read behavior after changes to an isolated role. Signed SQL receipts run in PrivilegeSqlExecutionTest. */
class SqlPrivilegeAuthorityE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @Test
    void grantAndRevokeControlNativeReadsThroughAuthenticatedHttp() {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String table = "privilege_" + suffix;
        String adminRole = "privilege_admin_" + suffix;
        String readRole = "privilege_reader_" + suffix;
        String qualified = CATALOG + "." + SCHEMA + "." + table;
        String principal = e2eUserIdentity().principal();
        var roles = new InMemoryRoleStore();
        var grants = new MutableGrantStore();
        dataSetup.createTestTable(CATALOG, SCHEMA, table, "id BIGINT, value BIGINT");
        try {
            sqlRunner.execute("INSERT INTO " + qualified + " VALUES (1, 10), (2, 20)");
            long sourceSnapshot = sqlRunner.execute("SELECT snapshot_id FROM " + qualified + "$snapshots")
                    .get(0).getLong("snapshot_id");
            roles.createRole(Role.of(adminRole));
            roles.createRole(Role.of(readRole));
            roles.grantRoleToUser(UserRoleAssignment.of(principal, adminRole));
            roles.grantRoleToUser(UserRoleAssignment.of(principal, readRole));
            grants.addGrant(PrivilegeGrant.of(adminRole, Privilege.OWNER, "CATALOG", CATALOG, null, null, null));
            grants.addGrant(PrivilegeGrant.of(readRole, Privilege.SELECT, "TABLE", CATALOG, SCHEMA, table, null));
            configureFeatureSecurity(new org.pangrova.security.policy.authorization.DynamicRbacAccessControl(
                    grants, roles,
                    new org.pangrova.security.rowfilter.RowLevelSecurityFilter(connectorPolicies()),
                    new org.pangrova.security.mask.ColumnMaskingProcessor(connectorPolicies())));
            roles.revokeRoleFromUser(principal, adminRole);
            String query = "SELECT SUM(value) AS total FROM " + qualified;
            assertThat(sqlRunner.execute(query).get(0).getLong("total")).isEqualTo(30L);
            // Both standalone branch/tag forms pass the same exact target authorization as ALTER TABLE.
            assertThat(sqlRunner.executeExpectingError("CREATE TAG forbidden_tag ON " + qualified).message())
                    .contains("ALTER");
            assertThat(sqlRunner.executeExpectingError("CREATE BRANCH forbidden_branch ON " + qualified).message())
                    .contains("ALTER");
            assertThat(sqlRunner.executeExpectingError("CALL " + CATALOG + ".warmup_table('" + SCHEMA + "."
                    + table + "', 'victim', 'ignored')").message()).contains("warmup_table requires");
            var warmup = sqlRunner.execute("CALL " + CATALOG + ".warmup_table('" + SCHEMA + "', '" + table + "')");
            assertThat(warmup.get(0).getLong("rows_touched")).isEqualTo(2L);

            String view = qualified + "_view";
            assertThat(sqlRunner.executeExpectingError("CREATE VIEW " + view + " AS SELECT 1 AS id").message())
                    .contains("CREATE_VIEW");
            roles.grantRoleToUser(UserRoleAssignment.of(principal, adminRole));
            grants.addGrant(PrivilegeGrant.of(readRole, Privilege.CREATE_VIEW, "SCHEMA",
                    CATALOG, SCHEMA, null, null));
            roles.revokeRoleFromUser(principal, adminRole);
            sqlRunner.execute("CREATE VIEW " + view + " AS SELECT 1 AS id");
            try {
                assertThat(sqlRunner.executeExpectingError("CREATE OR REPLACE VIEW " + view
                        + " AS SELECT 2 AS id").message()).contains("ALTER");
                assertThat(sqlRunner.executeExpectingError("DROP VIEW " + view).message()).contains("DROP");
            } finally {
                roles.grantRoleToUser(UserRoleAssignment.of(principal, adminRole));
                sqlRunner.execute("DROP VIEW " + view);
                assertThat(grants.revokeGrants(readRole, Privilege.CREATE_VIEW, CATALOG, SCHEMA, null)).isOne();
            }
            assertThat(grants.revokeGrants(readRole, Privilege.SELECT, CATALOG, SCHEMA, table)).isOne();
            roles.revokeRoleFromUser(principal, adminRole);
            assertThat(sqlRunner.executeExpectingError(query).message()).contains("lacks SELECT");
            assertThat(grants.listGrantsForRoles(Set.of(readRole))).isEmpty();
            String copy = qualified + "_copy";
            grants.addGrant(PrivilegeGrant.of(readRole, Privilege.CREATE_TABLE, "TABLE",
                    CATALOG, SCHEMA, table + "_copy", null));
            assertThat(sqlRunner.executeExpectingError("CREATE TABLE " + copy + " AS SELECT id FROM "
                    + qualified + " FOR VERSION AS OF " + sourceSnapshot).message()).contains("lacks SELECT");
            // A denied source must leave the authorized target name available.
            sqlRunner.executeDdl("CREATE TABLE " + copy + " (id BIGINT)");
            roles.grantRoleToUser(UserRoleAssignment.of(principal, adminRole));
            sqlRunner.executeDdl("DROP TABLE " + copy);
            roles.revokeRoleFromUser(principal, adminRole);

        } finally {
            clearFeatureSecurity();
            roles.dropRole(adminRole);
            roles.dropRole(readRole);
            sqlRunner.execute("DROP TABLE " + qualified);
        }
    }

    @Test
    void missingBearerCredentialCannotSubmitPrivilegeSql() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + coordinatorHttpPort()
                        + "/v1/query/submit"))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"sql\":\"GRANT SELECT ON TABLE iceberg_catalog.default.orders TO reader\"}"))
                .build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(401);
    }
}
