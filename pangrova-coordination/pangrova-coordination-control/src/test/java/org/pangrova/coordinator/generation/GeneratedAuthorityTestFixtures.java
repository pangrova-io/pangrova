package org.pangrova.coordinator.generation;

import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcEmbeddingModelRegistry;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Actual persistent model, INVOKER permissions and redo anchor for this leaf's generated contract tests. */
final class GeneratedAuthorityTestFixtures {
    private GeneratedAuthorityTestFixtures() {}

    static void provisionModel(DataSource dataSource) {
        var roles = new JdbcRoleStore(dataSource);
        roles.createRole(Role.of("model_owner"));
        roles.createRole(Role.of("model_invoker"));
        roles.grantRoleToUser(UserRoleAssignment.of("definition-owner", "model_owner"));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", "model_invoker"));
        var grants = new JdbcGrantStore(dataSource);
        grants.addGrant(PrivilegeGrant.of("model_owner", Privilege.MANAGE_MODEL, "MODEL", "catalog.embed",
                null, null, null));
        grants.addGrant(PrivilegeGrant.of("model_invoker", Privilege.USAGE_MODEL, "MODEL", "catalog.embed",
                null, null, null));
        var registry = new JdbcEmbeddingModelRegistry(dataSource);
        registry.validateSchema();
        registry.create(new EmbeddingModelDescriptor("catalog.embed",
                new EmbeddingModelDescriptor.ProviderRoute("ollama", "http://localhost:11434", ""),
                new EmbeddingModelDescriptor.EmbeddingContract(768, "", ""),
                new EmbeddingModelDescriptor.ServingLimits(32, 100), 0,
                new EmbeddingModelDescriptor.DeploymentFence("model-v7", "0".repeat(64))),
                new UserIdentity("definition-owner", Set.of(), Map.of(), Instant.EPOCH));
    }

    static DeferredAuthorizationScope scope(DataSource dataSource, QualifiedTableName table,
            ConnectorTableMetadata metadata, GeneratedColumnSet definitions) {
        var declaration = WriteDeclarationSnapshot.capture(table, metadata, definitions.toByteArray(), true);
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var models = ModelAuthorityFixtures.models().observe(connection, "alice", Set.of("catalog.embed"));
            var read = new DeferredAuthorizationScope.TablePermission(table,
                    Set.of("title", "body", "embedding"), Privilege.SELECT,
                    AuthorizedReadMode.SECURITY_TRANSFORMED, GeneratedProtectedInputFixtures.observations());
            var write = new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                    AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
            var scope = new DeferredAuthorizationScope(List.of(read, write),
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, models)));
            connection.commit();
            return scope;
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe fixture model authority", failure);
        }
    }

    static String recordCommit(WriteCommitJournal journal, DeferredAuthorizationScope scope) {
        return recordCommit(journal, scope, "generated-write");
    }

    static String recordCommit(WriteCommitJournal journal, DeferredAuthorizationScope scope, String queryId) {
        var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
        var intent = new WriteCommitFingerprint.Intent(queryId, "tenant-a", "lake", "sales.documents",
                "INSERT", 40L, new byte[]{42}, "alice", receipt, null);
        String fingerprint = WriteCommitFingerprint.compute(intent, List.of(new byte[]{1}));
        journal.recordIntent(new WriteCommitEntry(queryId, "lake", "sales.documents",
                WriteCommitState.PENDING, 1_000L, List.of(new byte[]{1}), "INSERT", fingerprint,
                "tenant-a", "alice", receipt, 40L, new byte[]{42}, fingerprint, null, null, 0, null, null, null));
        journal.markCommitted(queryId);
        return fingerprint;
    }
}
