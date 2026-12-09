/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.persistence.ai.postgresql.embedding;

import org.pangrova.ai.control.embedding.EmbeddingModelAlterTarget;
import org.pangrova.ai.control.embedding.EmbeddingModelRegistry;
import org.pangrova.ai.control.embedding.EmbeddingModelRevision;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelDropUnavailableException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.pangrova.common.concurrency.ThreadSafe;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * JDBC-backed implementation of {@link EmbeddingModelRegistry} for durable
 * embedding model configuration persistence.
 *
 * <p>Survives coordinator restarts by persisting model descriptors in the shared
 * metadata database. Uses optimistic concurrency via a version column for ALTER
 * operations: if the current DB version does not match the expected version, a
 * {@link VersionConflictException} is thrown and no update is applied.</p>
 *
 * <p>Access is decided by the {@code MODEL} privileges granted to the caller's current effective
 * roles: {@code MANAGE_MODEL} to register and alter a definition, {@code USAGE_MODEL} to invoke or
 * list it. The table stores no role names, so {@code GRANT}/{@code REVOKE} is the only way to
 * change model authority and one decision serves the Coordinator and this store.</p>
 *
 * <p>Call {@link #validateSchema()} after the canonical metadata migrations to validate the backing table.</p>
 */
@ThreadSafe
public final class JdbcEmbeddingModelRegistry implements EmbeddingModelRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcEmbeddingModelRegistry.class);

    private static final String TABLE = "pangrova_embedding_models";

    private static final String INSERT_SQL =
            "INSERT INTO " + TABLE
                    + " (model_name, provider, endpoint, dimension, api_key_secret,"
                    + "  max_batch_size, max_rps, query_prefix, document_prefix, version,"
                    + "  deployment_version, deployment_signature_sha256, incarnation_id,"
                    + "  has_dependents)"
                    + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private static final String SELECT_BY_NAME_SQL =
            "SELECT model_name, provider, endpoint, dimension, api_key_secret,"
                    + " max_batch_size, max_rps, query_prefix, document_prefix, version,"
                    + " deployment_version, deployment_signature_sha256, has_dependents"
                    + ", incarnation_id"
                    + " FROM " + TABLE + " WHERE model_name = ?";

    private static final String SELECT_ALL_SQL =
            "SELECT model_name, provider, endpoint, dimension, api_key_secret,"
                    + " max_batch_size, max_rps, query_prefix, document_prefix, version,"
                    + " deployment_version, deployment_signature_sha256, has_dependents"
                    + ", incarnation_id"
                    + " FROM " + TABLE;

    private static final String UPDATE_WITH_VERSION_SQL =
            "UPDATE " + TABLE
                    + " SET provider = ?, endpoint = ?, dimension = ?, api_key_secret = ?,"
                    + "     max_batch_size = ?, max_rps = ?, query_prefix = ?, document_prefix = ?,"
                    + "     version = ?, deployment_version = ?,"
                    + "     deployment_signature_sha256 = ?"
                    + " WHERE model_name = ? AND version = ? AND incarnation_id = ?";

    private static final String UPDATE_DEPENDENTS_SQL =
            "UPDATE " + TABLE + " SET has_dependents = ? WHERE model_name = ?";

    private final DataSource dataSource;

    /** Creates a registry whose authority is exactly the {@code MODEL} privileges in force. */
    public JdbcEmbeddingModelRegistry(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource required");
    }

    /**
     * Validates the canonical migrated schema without creating or upgrading any table.
     * Missing columns fail closed; only the metadata Flyway migration chain may change this schema.
     */
    public void validateSchema() {
        try (Connection conn = dataSource.getConnection();
             var stmt = conn.createStatement()) {
            try (var schema = stmt.executeQuery("SELECT model_name,provider,endpoint,dimension,api_key_secret,"
                    + "max_batch_size,max_rps,query_prefix,document_prefix,version,deployment_version,"
                    + "deployment_signature_sha256,incarnation_id,has_dependents "
                    + "FROM " + TABLE + " WHERE FALSE")) {
                schema.getMetaData();
            }
            LOG.info("event=embedding_model_registry_schema_validated");
        } catch (SQLException e) {
            throw new IllegalStateException("Embedding model registry requires the canonical metadata migrations", e);
        }
    }

    @Override
    public void authorizeCreate(String name, UserIdentity user) {
        try (Connection conn = dataSource.getConnection()) {
            EmbeddingModelGrantAuthority.require(
                    EmbeddingModelGrantAuthority.currentGrants(conn, user), user, name,
                    Privilege.MANAGE_MODEL, "CREATE");
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to read model management authority", failure);
        }
    }

    @Override
    public EmbeddingModelAlterTarget prepareAlter(String name, UserIdentity user) {
        try (Connection conn = dataSource.getConnection()) {
            // The target returned here is a hint only: ALTER re-reads both the grants and the
            // incarnation while holding the mutation lock, which is what makes a stale or
            // concurrently revoked target fail closed rather than the read below being atomic.
            List<PrivilegeGrant> grants = EmbeddingModelGrantAuthority.currentGrants(conn, user);
            var found = findRecordByName(conn, name);
            // Deny before reporting absence, so an unauthorized caller learns neither.
            EmbeddingModelGrantAuthority.require(grants, user, name, Privilege.MANAGE_MODEL, "ALTER");
            return found.orElseThrow(() -> new ModelNotFoundException(name)).alterTarget();
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to prepare embedding model alteration: " + name, e);
        }
    }

    @Override
    public void create(EmbeddingModelDescriptor descriptor, UserIdentity user) {
        if (descriptor.version() != 0) {
            throw new IllegalArgumentException("New model version must be 0, got: " + descriptor.version());
        }
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            AuthorizationTransactionGate.lockMutation(conn);
            EmbeddingModelGrantAuthority.require(
                    EmbeddingModelGrantAuthority.currentGrants(conn, user), user, descriptor.name(),
                    Privilege.MANAGE_MODEL, "CREATE");
            insert(conn, descriptor, java.util.UUID.randomUUID().toString(), false);
            conn.commit();
        } catch (SQLException e) {
            if (isUniqueConstraintViolation(e)) {
                throw new ModelAlreadyExistsException(descriptor.name());
            }
            throw new IllegalStateException("Failed to create embedding model: " + descriptor.name(), e);
        }
        LOG.info("event=embedding_model_created name={} provider={} dimension={} user={}",
                descriptor.name(), descriptor.provider(), descriptor.dimension(), user.principal());
    }

    @Override
    public EmbeddingModelDescriptor alter(
            EmbeddingModelAlterTarget target,
            EmbeddingModelDescriptor replacement, UserIdentity user) {
        String name = target.descriptor().name();
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            AuthorizationTransactionGate.lockMutation(conn);
            EmbeddingModelGrantAuthority.require(
                    EmbeddingModelGrantAuthority.currentGrants(conn, user), user, name,
                    Privilege.MANAGE_MODEL, "ALTER");
            RegisteredModel current = findRecordByName(conn, name)
                    .orElseThrow(() -> new ModelNotFoundException(name));
            EmbeddingModelRevision.requireValidReplacement(
                    name, current.descriptor(), replacement, target.descriptor().version());
            if (!current.incarnationId().equals(target.incarnationId())) {
                throw new VersionConflictException(
                        name, target.descriptor().version(), current.descriptor().version());
            }
            int rows = executeUpdateWithVersion(conn, replacement, target);
            if (rows == 0) {
                RegisteredModel actual = findRecordByName(conn, name).orElse(null);
                int actualVersion = actual != null ? actual.descriptor().version() : -1;
                throw new VersionConflictException(
                        name, target.descriptor().version(), actualVersion);
            }
            LOG.info("event=embedding_model_altered name={} version={}->{} user={}",
                    name, target.descriptor().version(), replacement.version(), user.principal());
            conn.commit();
            return replacement;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to alter embedding model: " + name, e);
        }
    }

    @Override
    public void drop(String name, boolean cascade, UserIdentity user) {
        try (Connection conn = dataSource.getConnection()) {
            List<PrivilegeGrant> grants = EmbeddingModelGrantAuthority.currentGrants(conn, user);
            var found = findRecordByName(conn, name);
            EmbeddingModelGrantAuthority.require(grants, user, name, Privilege.MANAGE_MODEL, "DROP");
            found.orElseThrow(() -> new ModelNotFoundException(name));
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to drop embedding model: " + name, e);
        }
        throw new ModelDropUnavailableException(name);
    }

    @Override
    public Optional<EmbeddingModelDescriptor> find(String name, UserIdentity user) {
        try (Connection conn = dataSource.getConnection()) {
            // Deny before reporting absence, exactly as the in-memory registry and the mutation paths
            // do: an unprivileged caller must not learn whether a model name is registered.
            EmbeddingModelGrantAuthority.require(
                    EmbeddingModelGrantAuthority.currentGrants(conn, user), user, name,
                    Privilege.USAGE_MODEL, "FIND");
            return findRecordByName(conn, name).map(RegisteredModel::descriptor);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to find embedding model: " + name, e);
        }
    }

    @Override
    public List<EmbeddingModelDescriptor> listAll(UserIdentity user) {
        try (Connection conn = dataSource.getConnection()) {
            // The caller's grant set is read once: visibility is a per-name decision over that set,
            // not a query per registered model.
            List<PrivilegeGrant> grants = EmbeddingModelGrantAuthority.currentGrants(conn, user);
            var result = new ArrayList<EmbeddingModelDescriptor>();
            try (PreparedStatement ps = conn.prepareStatement(SELECT_ALL_SQL);
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString("model_name");
                    if (EmbeddingModelGrantAuthority.covers(grants, name, Privilege.USAGE_MODEL)) {
                        result.add(rowToDescriptor(rs));
                    }
                }
            }
            return List.copyOf(result);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to list embedding models", e);
        }
    }

    /**
     * Registers a model name as having dependent auto-embedding columns.
     */
    public void registerDependency(String modelName) {
        setDependents(modelName, true);
    }

    /**
     * Removes a model dependency registration.
     */
    public void removeDependency(String modelName) {
        setDependents(modelName, false);
    }

    // ── Internal helpers ──

    private Optional<RegisteredModel> findRecordByName(Connection conn, String name)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SELECT_BY_NAME_SQL)) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(new RegisteredModel(
                            rowToDescriptor(rs), rs.getString("incarnation_id")));
                }
                return Optional.empty();
            }
        }
    }

    private void insert(
            Connection conn, EmbeddingModelDescriptor d,
            String incarnationId, boolean hasDependents)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
            int parameter = 1;
            ps.setString(parameter++, d.name());
            ps.setString(parameter++, d.provider());
            ps.setString(parameter++, d.endpoint());
            ps.setInt(parameter++, d.dimension());
            ps.setString(parameter++, d.apiKeySecret());
            ps.setInt(parameter++, d.maxBatchSize());
            ps.setInt(parameter++, d.maxRequestsPerSecond());
            ps.setString(parameter++, d.queryPrefix());
            ps.setString(parameter++, d.documentPrefix());
            ps.setInt(parameter++, d.version());
            ps.setString(parameter++, d.deploymentVersion());
            ps.setString(parameter++, d.deploymentSignatureSha256());
            ps.setString(parameter++, incarnationId);
            ps.setBoolean(parameter, hasDependents);
            ps.executeUpdate();
        }
    }

    private static boolean isUniqueConstraintViolation(SQLException failure) {
        SQLException current = failure;
        while (current != null) {
            String sqlState = current.getSQLState();
            if ("23505".equals(sqlState) || "23000".equals(sqlState)) {
                return true;
            }
            current = current.getNextException();
        }
        return false;
    }

    private int executeUpdateWithVersion(
            Connection conn,
            EmbeddingModelDescriptor updated,
            EmbeddingModelAlterTarget target) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(UPDATE_WITH_VERSION_SQL)) {
            int parameter = 1;
            ps.setString(parameter++, updated.provider());
            ps.setString(parameter++, updated.endpoint());
            ps.setInt(parameter++, updated.dimension());
            ps.setString(parameter++, updated.apiKeySecret());
            ps.setInt(parameter++, updated.maxBatchSize());
            ps.setInt(parameter++, updated.maxRequestsPerSecond());
            ps.setString(parameter++, updated.queryPrefix());
            ps.setString(parameter++, updated.documentPrefix());
            ps.setInt(parameter++, updated.version());
            ps.setString(parameter++, updated.deploymentVersion());
            ps.setString(parameter++, updated.deploymentSignatureSha256());
            ps.setString(parameter++, updated.name());
            ps.setInt(parameter++, target.descriptor().version());
            ps.setString(parameter++, target.incarnationId());
            return ps.executeUpdate();
        }
    }

    private void setDependents(String modelName, boolean hasDependents) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(UPDATE_DEPENDENTS_SQL)) {
            ps.setBoolean(1, hasDependents);
            ps.setString(2, modelName);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to update dependents flag for model: " + modelName, e);
        }
    }

    private static EmbeddingModelDescriptor rowToDescriptor(ResultSet rs) throws SQLException {
        return new EmbeddingModelDescriptor(
                rs.getString("model_name"),
                new EmbeddingModelDescriptor.ProviderRoute(
                        rs.getString("provider"),
                        rs.getString("endpoint"),
                        rs.getString("api_key_secret")),
                new EmbeddingModelDescriptor.EmbeddingContract(
                        rs.getInt("dimension"),
                        rs.getString("query_prefix"),
                        rs.getString("document_prefix")),
                new EmbeddingModelDescriptor.ServingLimits(
                        rs.getInt("max_batch_size"), rs.getInt("max_rps")),
                rs.getInt("version"),
                new EmbeddingModelDescriptor.DeploymentFence(
                        rs.getString("deployment_version"),
                        rs.getString("deployment_signature_sha256")));
    }

    private record RegisteredModel(
            EmbeddingModelDescriptor descriptor,
            String incarnationId) {

        private EmbeddingModelAlterTarget alterTarget() {
            return new EmbeddingModelAlterTarget(descriptor, incarnationId);
        }
    }
}
