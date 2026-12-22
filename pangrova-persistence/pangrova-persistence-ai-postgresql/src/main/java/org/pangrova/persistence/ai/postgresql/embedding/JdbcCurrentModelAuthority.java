package org.pangrova.persistence.ai.postgresql.embedding;

import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.common.api.annotation.Internal;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Current PostgreSQL model contracts guarded by the {@code USAGE_MODEL} privilege that the
 * principal's roles actually hold, which is the same privilege the Coordinator checks before it
 * places a model-invoking fragment on a Worker.
 */
@Internal
public final class JdbcCurrentModelAuthority implements CurrentModelAuthority {

    /**
     * The deferred receipt records the authenticated principal, and the connector session that
     * produced it carries no identity-group claim, so group-mapped roles cannot be re-resolved at
     * publication time. Direct role assignments are the authority here; granting a model privilege
     * to a group-mapped role takes effect on the foreground path.
     */
    private static final Set<String> NO_SESSION_GROUPS = Set.of();

    /** Captures exact model incarnations after checking current model usage privilege. */
    @Override
    public List<ModelSnapshot> observe(Connection connection, String principal, Set<String> modelNames)
            throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
        var grants = currentGrants(connection, principal);
        var rows = readModels(connection, new TreeSet<>(modelNames));
        var snapshots = new ArrayList<ModelSnapshot>(rows.size());
        for (Map.Entry<String, ModelSnapshot> entry : rows.entrySet()) {
            requireUsage(grants, principal, entry.getKey());
            snapshots.add(entry.getValue());
        }
        return List.copyOf(snapshots);
    }

    /** Compares current model incarnation, revision and deployment on the same publication connection. */
    @Override
    public void requireCurrent(Connection connection, String principal, List<ModelSnapshot> expected)
            throws SQLException {
        if (expected.isEmpty()) {
            return;
        }
        AuthorizationTransactionGate.lockPublication(connection);
        var grants = currentGrants(connection, principal);
        var names = new TreeSet<String>();
        expected.forEach(model -> names.add(model.logicalName()));
        var rows = readModels(connection, names);
        for (ModelSnapshot model : expected) {
            requireUsage(grants, principal, model.logicalName());
            if (!rows.get(model.logicalName()).equals(model)) {
                throw new AuthorizationDeniedException(
                        "Model contract changed; securely recompile the generated intent");
            }
        }
    }

    private static List<PrivilegeGrant> currentGrants(Connection connection, String principal)
            throws SQLException {
        return JdbcRoleStore.read(connection, principal, NO_SESSION_GROUPS).grants();
    }

    private static void requireUsage(List<PrivilegeGrant> grants, String principal, String name) {
        if (!EmbeddingModelGrantAuthority.covers(grants, name, Privilege.USAGE_MODEL)) {
            throw new AuthorizationDeniedException(
                    "Current model invocation authority is absent or revoked: " + name);
        }
    }

    /** Reads every requested model in one query, ordered by name, rejecting any that is absent. */
    private static Map<String, ModelSnapshot> readModels(Connection connection, Set<String> names)
            throws SQLException {
        var models = new LinkedHashMap<String, ModelSnapshot>();
        if (names.isEmpty()) {
            return models;
        }
        try (var statement = connection.prepareStatement("SELECT model_name,incarnation_id,version,"
                + "deployment_version,deployment_signature_sha256 FROM pangrova_embedding_models"
                + " WHERE model_name = ANY (?) ORDER BY model_name")) {
            var modelNames = connection.createArrayOf("text", names.toArray(String[]::new));
            try {
                statement.setArray(1, modelNames);
                collectModels(statement, models);
            } finally {
                modelNames.free();
            }
        }
        for (String name : names) {
            if (!models.containsKey(name)) {
                throw new AuthorizationDeniedException(
                        "Current model invocation authority is absent or revoked: " + name);
            }
        }
        return models;
    }

    /** Maps the statement's result rows, closing the cursor with the owning statement. */
    private static void collectModels(PreparedStatement statement, Map<String, ModelSnapshot> models)
            throws SQLException {
        try (var result = statement.executeQuery()) {
            while (result.next()) {
                String name = result.getString("model_name");
                try {
                    models.put(name, new ModelSnapshot(name, result.getString("incarnation_id"),
                            result.getInt("version"), result.getString("deployment_version"),
                            result.getString("deployment_signature_sha256")));
                } catch (IllegalArgumentException invalidContract) {
                    throw new AuthorizationDeniedException(
                            "Current model is not bound to an exact deployment: " + name);
                }
            }
        }
    }
}
