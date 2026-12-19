package org.pangrova.persistence.catalog.postgresql.catalog;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import org.pangrova.metadata.api.enums.InvalidationType;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setJson;

import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.transaction.PostgresCatalogPersistenceBase;

/** PostgreSQL implementation of {@link CatalogDeploymentRepository}; borrows the DataSource. */
public final class PostgresCatalogDeploymentRepository extends PostgresCatalogPersistenceBase
        implements CatalogDeploymentRepository, org.pangrova.persistence.catalog.api.catalog.CatalogStartupSeeds {
    private static final int INSERT_STORAGE_CONTRACT_PARAMETER = 11;
    private static final int UPDATE_PREVIOUS_REVISION_PARAMETER = 11;
    private static final int UPDATE_DEPLOYMENT_USE_PARAMETER = 12;
    private static final String INSERT_CATALOG_SQL =
            "INSERT INTO catalog_definitions (name, type, provider, state, properties, comment, "
                    + "allowed_tenants, incarnation_id, revision, deployment_use, storage_contract) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,?,?) "
                    + "ON CONFLICT (name) DO NOTHING";
    private static final String UPDATE_CATALOG_SQL =
            "UPDATE catalog_definitions SET type=?, provider=?, state=?, properties=?, comment=?, "
                    + "allowed_tenants=?, revision=?, storage_contract=? "
                    + "WHERE name=? AND incarnation_id=? AND revision=? "
                    + "AND deployment_use=?";
    private static final String INSERT_CATALOG_REVISION_SQL = "INSERT INTO catalog_descriptor_revisions "
            + "(name, type, provider, state, properties, comment, allowed_tenants, "
            + "incarnation_id, revision, deployment_use, storage_contract) VALUES (?,?,?,?,?,?,?,?,?,?,?)";

    public PostgresCatalogDeploymentRepository(DataSource dataSource) {
        super(dataSource);
    }

    @Override
    public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        // A later revision is an update of a live predecessor. An upsert here would
        // recreate an already dropped incarnation when there is no current row.
        executeMutation("save catalog descriptor", descriptor.name(), InvalidationType.CATALOG, conn -> {
            try (PreparedStatement current = conn.prepareStatement(
                    descriptor.revision() == 1 ? INSERT_CATALOG_SQL : UPDATE_CATALOG_SQL);
                    PreparedStatement history = conn.prepareStatement(INSERT_CATALOG_REVISION_SQL)) {
                if (descriptor.revision() == 1) {
                    bindSaveCatalog(current, descriptor);
                } else {
                    bindCatalogUpdate(current, descriptor);
                }
                if (current.executeUpdate() != 1) {
                    throw new MetastoreException(
                            "Catalog revision fence rejected save: " + descriptor.name());
                }
                bindSaveCatalog(history, descriptor);
                history.executeUpdate();
                return true;
            }
        });
    }

    private static final String SELECT_SEED = "SELECT r.* FROM catalog_startup_seeds s "
            + "JOIN catalog_descriptor_revisions r USING (name, incarnation_id, revision) WHERE s.name=?";

    @Override
    public Optional<CatalogDescriptor> findStartupSeed(String name) {
        return executeQuery(SELECT_SEED, ps -> ps.setString(1, name),
                rows -> rows.next() ? Optional.of(mapCatalogDescriptor(rows)) : Optional.empty());
    }

    @Override
    public boolean seedCatalog(CatalogDescriptor seed) {
        if (seed.revision() != 1 || seed.type() != CatalogType.CONNECTOR || seed.state() != CatalogState.ACTIVE
                || seed.deploymentUse() != CatalogDeploymentUse.SERVING) {
            throw new IllegalArgumentException("Expected an initial active connector catalog");
        }
        return executeMutation("seed catalog", seed.name(), InvalidationType.CATALOG, conn -> {
            if (executeUpdate(conn, "INSERT INTO catalog_startup_seeds (name, incarnation_id) VALUES (?,?) "
                    + "ON CONFLICT (name) DO NOTHING", ps -> {
                        ps.setString(1, seed.name());
                        ps.setString(2, seed.incarnationId());
                    }) == 0) {
                try (var replay = conn.prepareStatement(SELECT_SEED)) {
                    replay.setString(1, seed.name());
                    try (var rows = replay.executeQuery()) {
                        if (!rows.next() || !seed.sameDefinition(mapCatalogDescriptor(rows))) {
                            throw new MetastoreException("Startup catalog definition differs: " + seed.name());
                        }
                    }
                }
                return false;
            }
            int inserted = executeUpdate(conn, INSERT_CATALOG_SQL, ps -> bindSaveCatalog(ps, seed));
            // Check after acquiring the unique name slot. A competing SQL create/drop may
            // complete while insertion waits. Even a retired SQL name cannot be adopted.
            try (var history = conn.prepareStatement("SELECT 1 FROM catalog_descriptor_revisions WHERE name=?")) {
                history.setString(1, seed.name());
                try (var rows = history.executeQuery()) {
                    if (inserted != 1 || rows.next()) {
                        throw new MetastoreException("Startup catalog name already belongs to SQL: " + seed.name());
                    }
                }
            }
            executeUpdate(conn, INSERT_CATALOG_REVISION_SQL, ps -> bindSaveCatalog(ps, seed));
            return true;
        });
    }

    @Override
    public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        String sql = "SELECT name, type, provider, state, properties, comment, allowed_tenants, "
                + "incarnation_id, revision, deployment_use, storage_contract "
                + "FROM catalog_definitions WHERE name=?";
        return executeQuery(sql, ps -> ps.setString(1, name),
                rs -> rs.next() ? Optional.of(mapCatalogDescriptor(rs)) : Optional.empty());
    }

    @Override
    public Optional<CatalogDeploymentIdentity> findCurrentDeployment(String name) {
        String sql = "SELECT name, incarnation_id, revision FROM catalog_definitions WHERE name=?";
        return executeQuery(sql, ps -> ps.setString(1, name), rs -> rs.next()
                ? Optional.of(new CatalogDeploymentIdentity(rs.getString(1), rs.getString(2), rs.getLong(3)))
                : Optional.empty());
    }

    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnationId, long revision) {
        if (name == null || name.isBlank() || incarnationId == null
                || incarnationId.isBlank() || revision <= 0) {
            return Optional.empty();
        }
        String sql = "SELECT name, type, provider, state, properties, comment, allowed_tenants, "
                + "incarnation_id, revision, deployment_use, storage_contract FROM catalog_descriptor_revisions "
                + "WHERE name=? AND incarnation_id=? AND revision=?";
        return executeQuery(sql, ps -> {
            ps.setString(1, name);
            ps.setString(2, incarnationId);
            ps.setLong(3, revision);
        }, rs -> rs.next() ? Optional.of(mapCatalogDescriptor(rs)) : Optional.empty());
    }

    @Override
    public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
        String sql = "DELETE FROM catalog_definitions WHERE name=? AND incarnation_id=? AND revision=?";
        return executeMutation("delete catalog descriptor", expected.catalogName(), InvalidationType.CATALOG,
                conn -> executeUpdate(conn, sql, ps -> {
                    ps.setString(1, expected.catalogName());
                    ps.setString(2, expected.incarnationId());
                    ps.setLong(3, expected.revision());
                }) == 1);
    }

    @Override
    public List<CatalogDescriptor> listAllCatalogDescriptors() {
        String sql = "SELECT name, type, provider, state, properties, comment, allowed_tenants, "
                + "incarnation_id, revision, deployment_use, storage_contract "
                + "FROM catalog_definitions";
        return executeQuery(sql, ps -> { }, this::mapCatalogDescriptors);
    }

    private void bindSaveCatalog(PreparedStatement ps, CatalogDescriptor d) throws SQLException {
        ps.setString(1, d.name());
        ps.setString(2, d.type().name());
        ps.setString(3, d.provider());
        ps.setString(4, d.state().name());
        setJson(ps, 5, toJson(d.properties()));
        ps.setString(6, d.comment());
        setJson(ps, 7, toJson(d.allowedTenants()));
        ps.setString(8, d.incarnationId());
        ps.setLong(9, d.revision());
        ps.setString(10, d.deploymentUse().name());
        setJson(ps, INSERT_STORAGE_CONTRACT_PARAMETER, storageJson(d.storageContract()));
    }

    private void bindCatalogUpdate(PreparedStatement ps, CatalogDescriptor d) throws SQLException {
        ps.setString(1, d.type().name());
        ps.setString(2, d.provider());
        ps.setString(3, d.state().name());
        setJson(ps, 4, toJson(d.properties()));
        ps.setString(5, d.comment());
        setJson(ps, 6, toJson(d.allowedTenants()));
        ps.setLong(7, d.revision());
        setJson(ps, 8, storageJson(d.storageContract()));
        ps.setString(9, d.name());
        ps.setString(10, d.incarnationId());
        ps.setLong(UPDATE_PREVIOUS_REVISION_PARAMETER, d.revision() - 1);
        ps.setString(UPDATE_DEPLOYMENT_USE_PARAMETER, d.deploymentUse().name());
    }

    private CatalogDescriptor mapCatalogDescriptor(ResultSet rs) throws SQLException {
        return new CatalogDescriptor(
                rs.getString("name"),
                CatalogType.valueOf(rs.getString("type")),
                rs.getString("provider"),
                CatalogState.valueOf(rs.getString("state")),
                fromJsonMap(rs.getString("properties")),
                rs.getString("comment"),
                fromJsonSet(rs.getString("allowed_tenants")),
                rs.getString("incarnation_id"),
                rs.getLong("revision"),
                CatalogDeploymentUse.valueOf(rs.getString("deployment_use")),
                fromStorageJson(rs.getString("storage_contract")));
    }

    private List<CatalogDescriptor> mapCatalogDescriptors(ResultSet rs) throws SQLException {
        List<CatalogDescriptor> list = new ArrayList<>();
        while (rs.next()) {
            list.add(mapCatalogDescriptor(rs));
        }
        return list;
    }

    private static String storageJson(ConnectorStorageContract contract) {
        if (contract == null) return null;
        try {
            return CanonicalJsonMapper.writeValueAsString(contract);
        } catch (JsonProcessingException failure) {
            throw new MetastoreException("Storage contract serialization failed", failure);
        }
    }

    private static ConnectorStorageContract fromStorageJson(String json) {
        if (json == null) return null;
        try {
            return CanonicalJsonMapper.readValue(json, ConnectorStorageContract.class);
        } catch (JsonProcessingException failure) {
            throw new MetastoreException("Storage contract deserialization failed", failure);
        }
    }

    private Map<String, String> fromJsonMap(String json) {
        if (json == null) return Map.of();
        try {
            return CanonicalJsonMapper.readValue(json, new TypeReference<>() { });
        } catch (JsonProcessingException e) {
            throw new MetastoreException("JSON deserialization failed", e);
        }
    }

    private Set<String> fromJsonSet(String json) {
        if (json == null) return Set.of();
        try {
            return CanonicalJsonMapper.readValue(json, new TypeReference<>() { });
        } catch (JsonProcessingException e) {
            throw new MetastoreException("JSON deserialization failed", e);
        }
    }
}
