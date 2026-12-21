package org.pangrova.persistence.ai.postgresql.embedding;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.policy.GroupRoleMapping;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcCurrentModelAuthorityTest extends ContainerTestBase {
    private static final String ADMIN_ROLE = "model_admin";
    private static final String USAGE_ROLE = "model_usage";
    private static final String PRINCIPAL = "model_user";
    private static final String SIGNATURE = "04" + "00".repeat(31);
    private static final UserIdentity ADMIN = new UserIdentity("model_owner", Set.of(), Map.of(), Instant.EPOCH);
    private DataSource dataSource;
    private JdbcRoleStore roles;
    private JdbcGrantStore grants;
    private JdbcEmbeddingModelRegistry registry;
    private final JdbcCurrentModelAuthority authority = new JdbcCurrentModelAuthority();

    @BeforeEach
    void setUp() throws Exception {
        dataSource = MigratedPostgres.create();
        roles = new JdbcRoleStore(dataSource);
        grants = new JdbcGrantStore(dataSource);
        roles.createRole(Role.of(ADMIN_ROLE));
        roles.createRole(Role.of(USAGE_ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(ADMIN.principal(), ADMIN_ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(PRINCIPAL, USAGE_ROLE));
        grants.addGrant(modelGrant(ADMIN_ROLE, Privilege.MANAGE_MODEL, "*"));
        grants.addGrant(modelGrant(USAGE_ROLE, Privilege.USAGE_MODEL, "*"));
        registry = new JdbcEmbeddingModelRegistry(dataSource);
        registry.validateSchema();
        registry.create(model("model-a", new EmbeddingModelDescriptor.DeploymentFence("model-v7", SIGNATURE)), ADMIN);
    }

    @Test
    void observesSortedImmutableExactContractsAndRetainsAuthorizationGateUntilCallerEndsTransaction() throws Exception {
        registry.create(model("model-z", new EmbeddingModelDescriptor.DeploymentFence("model-v7", SIGNATURE)), ADMIN);
        try (var connection = dataSource.getConnection(); var mutation = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            mutation.setAutoCommit(false);
            var snapshots = authority.observe(connection, PRINCIPAL, Set.of("model-z", "model-a"));
            assertThat(snapshots).extracting(ModelSnapshot::logicalName).containsExactly("model-a", "model-z");
            for (var snapshot : snapshots) {
                assertThat(snapshot.incarnation()).isNotBlank();
                assertThat(snapshot.configurationVersion()).isZero();
                assertThat(snapshot.deploymentVersion()).isEqualTo("model-v7");
                assertThat(snapshot.signature()).isEqualTo(SIGNATURE);
            }
            assertThatThrownBy(() -> snapshots.add(snapshots.get(0)))
                    .isInstanceOf(UnsupportedOperationException.class);
            authority.requireCurrent(connection, PRINCIPAL, snapshots);
            assertThat(tryMutationGate(mutation)).isFalse();
            connection.rollback();
            assertThat(tryMutationGate(mutation)).isTrue();
            mutation.rollback();
        }
    }

    @ParameterizedTest
    @EnumSource(ChangedContract.class)
    void rejectsEachChangedContractDimension(ChangedContract changed) throws Exception {
        var observed = observeCommitted();
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            assertThat(statement.executeUpdate(changed.sql)).isEqualTo(1);
        }
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> authority.requireCurrent(connection, PRINCIPAL, observed))
                    .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("Model contract changed");
            connection.rollback();
        }
    }

    @Test
    void revokingTheModelGrantOrTheRoleThatCarriesItDeniesObservationAndReceiptReuse() throws Exception {
        var observed = observeCommitted();
        revokeUsageGrant();
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of("model-a")))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThatThrownBy(() -> authority.requireCurrent(connection, PRINCIPAL, observed))
                    .isInstanceOf(AuthorizationDeniedException.class);
            connection.rollback();
        }

        // Re-granting then withdrawing the membership must deny identically: authority is the
        // effective grant set, whichever way the caller loses it.
        grants.addGrant(modelGrant(USAGE_ROLE, Privilege.USAGE_MODEL, "*"));
        assertThat(roles.revokeRoleFromUser(PRINCIPAL, USAGE_ROLE)).isTrue();
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of("model-a")))
                    .isInstanceOf(AuthorizationDeniedException.class);
            connection.rollback();
        }
    }

    @Test
    void grantReachedOnlyThroughAnIdPGroupMappingAuthorizesModelUsage() {
        assertThat(roles.revokeRoleFromUser(PRINCIPAL, USAGE_ROLE)).isTrue();
        roles.mapGroupToRole(GroupRoleMapping.of("vector-search", USAGE_ROLE));

        // The caller has no direct role at all: only the mapped group reaches the privilege.
        assertThat(registry.find("model-a", groupBearer()).orElseThrow().name()).isEqualTo("model-a");
        assertThat(registry.listAll(groupBearer())).extracting(EmbeddingModelDescriptor::name)
                .containsExactly("model-a");
    }

    @Test
    void usageGrantNamingAnotherModelCannotObserveThisModel() throws Exception {
        revokeUsageGrant();
        grants.addGrant(modelGrant(USAGE_ROLE, Privilege.USAGE_MODEL, "other-model"));
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of("model-a")))
                    .isInstanceOf(AuthorizationDeniedException.class)
                    .hasMessageContaining("model-a");
            connection.rollback();
        }
    }

    @Test
    void usesCallerConnectionForUncommittedModelStateWithoutEndingTheTransaction() throws Exception {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE pangrova_embedding_models SET version=7 WHERE model_name='model-a'");
            }
            var observed = authority.observe(connection, PRINCIPAL, Set.of("model-a"));
            assertThat(observed.get(0).configurationVersion()).isEqualTo(7);
            authority.requireCurrent(connection, PRINCIPAL, observed);
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE pangrova_embedding_models SET version=8 WHERE model_name='model-a'");
            }
            assertThatThrownBy(() -> authority.requireCurrent(connection, PRINCIPAL, observed))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(connection.isClosed()).isFalse();
            assertThat(connection.getAutoCommit()).isFalse();
            assertThat(modelVersion(connection)).isEqualTo(8);
            try (var independent = dataSource.getConnection()) {
                assertThat(modelVersion(independent)).isZero();
            }
            connection.rollback();
            assertThat(modelVersion(connection)).isZero();
        }
    }

    @Test
    void emptyValidationIsANoopWhileEmptyObservationStillRequiresTheTransactionGate() throws Exception {
        try (var connection = dataSource.getConnection(); var mutation = dataSource.getConnection()) {
            assertThatCode(() -> authority.requireCurrent(connection, "unassigned", List.of()))
                    .doesNotThrowAnyException();
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("explicit transaction");
            connection.setAutoCommit(false);
            assertThat(authority.observe(connection, PRINCIPAL, Set.of())).isEmpty();
            assertThat(tryMutationGate(mutation)).isFalse();
            connection.rollback();
        }
    }

    @Test
    void absentOrUnboundModelsCannotBecomeAuthoritySnapshots() throws Exception {
        registry.create(model("unbound", EmbeddingModelDescriptor.DeploymentFence.unbound()), ADMIN);
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of("absent")))
                    .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("absent or revoked");
            assertThatThrownBy(() -> authority.observe(connection, PRINCIPAL, Set.of("unbound")))
                    .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("exact deployment");
            connection.rollback();
        }
    }

    private List<ModelSnapshot> observeCommitted() throws Exception {
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var models = authority.observe(connection, PRINCIPAL, Set.of("model-a"));
            connection.commit();
            return models;
        }
    }

    /** Emulates {@code REVOKE USAGE_MODEL ON MODEL * FROM model_usage} through the grant store. */
    private void revokeUsageGrant() {
        var usage = grants.listGrantsForRoles(Set.of(USAGE_ROLE)).stream()
                .filter(grant -> grant.privilege() == Privilege.USAGE_MODEL)
                .toList();
        assertThat(usage).hasSize(1);
        assertThat(grants.revokeGrant(usage.get(0).id())).isTrue();
    }

    private static UserIdentity groupBearer() {
        return new UserIdentity(PRINCIPAL, Set.of("vector-search"), Map.of(), Instant.EPOCH);
    }

    private static PrivilegeGrant modelGrant(String role, Privilege privilege, String modelName) {
        return PrivilegeGrant.of(role, privilege, "MODEL", modelName, null, null, null);
    }

    private static int modelVersion(Connection connection) throws Exception {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(
                "SELECT version FROM pangrova_embedding_models WHERE model_name='model-a'")) {
            assertThat(rows.next()).isTrue();
            return rows.getInt(1);
        }
    }

    private static boolean tryMutationGate(Connection connection) throws Exception {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(
                "SELECT pg_try_advisory_xact_lock(207578817, 1)")) {
            assertThat(rows.next()).isTrue();
            return rows.getBoolean(1);
        }
    }

    private static EmbeddingModelDescriptor model(String name, EmbeddingModelDescriptor.DeploymentFence fence) {
        return new EmbeddingModelDescriptor(name,
                new EmbeddingModelDescriptor.ProviderRoute("openai-compatible", "https://model.example/v1", "secret"),
                new EmbeddingModelDescriptor.EmbeddingContract(128, "", ""),
                new EmbeddingModelDescriptor.ServingLimits(32, 100), 0, fence);
    }

    private enum ChangedContract {
        INCARNATION("UPDATE pangrova_embedding_models SET incarnation_id='replacement-model' "
                + "WHERE model_name='model-a'"),
        CONFIGURATION("UPDATE pangrova_embedding_models SET version=1 WHERE model_name='model-a'"),
        DEPLOYMENT("UPDATE pangrova_embedding_models SET deployment_version='model-v8' WHERE model_name='model-a'"),
        SIGNATURE("UPDATE pangrova_embedding_models SET deployment_signature_sha256='05"
                + "00".repeat(31) + "' WHERE model_name='model-a'");

        private final String sql;

        ChangedContract(String sql) {
            this.sql = sql;
        }
    }
}
