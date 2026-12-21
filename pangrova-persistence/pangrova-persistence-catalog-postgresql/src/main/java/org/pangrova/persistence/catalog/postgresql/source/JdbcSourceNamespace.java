package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;

import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Checks old immutable source objects against the actual current catalog storage namespace. */
final class JdbcSourceNamespace {
    private static final int MAX_NAMESPACE_LENGTH = 8192;
    private static final String EXTERNAL_OSS_PREFIX = "external.storage.oss.";
    private static final String NATIVE_OSS_PREFIX = "native.storage.oss.";

    private JdbcSourceNamespace() {}

    /** Install the tenant-scoped parent row under the caller's catalog guard and transaction. */
    static boolean ensureSchema(Connection connection, SourceCatalogDeployment deployment,
            String tenant, String schema) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_schemas(catalog_name,catalog_incarnation,tenant_id,schema_name)
                VALUES(?,?,?,?) ON CONFLICT (catalog_name,catalog_incarnation,tenant_id,schema_name) DO NOTHING
                """)) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setString(3, tenant);
            statement.setString(4, schema);
            return statement.executeUpdate() == 1;
        }
    }

    static void requireCurrent(Connection connection, SourceCatalogDeployment deployment, String datasetUri)
        throws SQLException {
        try (var statement = connection.prepareStatement("SELECT properties->>'warehouse' FROM catalog_definitions "
            + "WHERE name=? AND incarnation_id=? AND revision=? AND state='ACTIVE' FOR SHARE")) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setLong(3, deployment.revision());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SecurityException("Current source deployment is unavailable");
                var namespace = location(result.getString(1));
                var dataset = location(datasetUri);
                if (!namespace.kind().equals(dataset.kind()) || !Objects.equals(namespace.authority(), dataset
                    .authority())
                    || dataset.path().equals(namespace.path()) || !dataset.path().startsWith(namespace.path())) {
                    throw new SecurityException("Accepted source objects are outside the current catalog namespace");
                }
            }
        }
    }

    /** Frozen literal provider namespace from the exact locked catalog revision, without obtaining credentials. */
    static String exactRevisionScope(Connection connection, SourceCatalogDeployment deployment, String datasetUri)
            throws SQLException {
        if (!datasetUri.startsWith("s3://")) return "";
        requireCurrent(connection, deployment, datasetUri);
        return s3RevisionLocation(connection, deployment, datasetUri, AcceptedSourceSnapshot.REVISION_PROFILE)
                .revisionScopeSha256();
    }

    /**
     * Non-secret projection of an actual locked managed catalog route. This is an immutable
     * data identity only: it does not create a source, issue an object lease, establish a
     * provider version or qualify Native production. The existing public managed route
     * selection above remains S3-only until its actual provider cohort is admitted.
     */
    static ObjectLocation projectManagedRevisionLocation(Connection connection, SourceCatalogDeployment deployment,
            String tenant, String datasetUri) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(connection, tenant, deployment);
        if (datasetUri.startsWith("s3://")) {
            requireCurrent(connection, deployment, datasetUri);
            return s3RevisionLocation(connection, deployment, datasetUri, AcceptedSourceSnapshot.REVISION_PROFILE);
        }
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
        if (!"lance".equals(declaration.provider()) || !datasetUri.startsWith("oss://")) {
            throw new IllegalArgumentException("Managed revision projection requires the original remote provider");
        }
        StorageObjectScope.object("oss", declaration.properties().get("warehouse"), datasetUri);
        return ossRevisionLocation(AcceptedSourceSnapshot.REVISION_PROFILE, declaration.properties(), datasetUri);
    }

    /** Project the same ordinary original remote provider, without credentials or a new qualification. */
    static ObjectLocation projectOrdinaryWriteLocation(Connection connection, SourceCatalogDeployment deployment,
            String tenant, String datasetUri) throws SQLException {
        var provider = StorageObjectScope.requireRemoteProvider(datasetUri);
        if (provider == StorageType.S3) {
            JdbcCatalogWriteGuard.requireCatalog(connection, tenant, deployment);
            var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
            if (!"lance".equals(declaration.provider())) {
                throw new IllegalArgumentException("Ordinary S3 requires its original Lance catalog");
            }
            requireCurrent(connection, deployment, datasetUri);
            return s3RevisionLocation(connection, deployment, datasetUri, AcceptedSourceSnapshot.REVISION_PROFILE);
        }
        return projectManagedOssWriteLocation(connection, deployment, tenant, datasetUri);
    }

    /** Pure original managed OSS write-route identity, shared by independent authorized release owners. */
    static ObjectLocation projectManagedOssWriteLocation(Connection connection,
            SourceCatalogDeployment deployment,
            String tenant, String datasetUri) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(connection, tenant, deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
        if (!"lance".equals(declaration.provider()) || !datasetUri.startsWith("oss://")) {
            throw new IllegalArgumentException("Managed write requires its explicitly declared OSS route");
        }
        var properties = declaration.properties();
        StorageObjectScope.object("oss", properties.get("warehouse"), datasetUri);
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(properties);
        return ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.OSS, datasetUri,
                properties.get(NATIVE_OSS_PREFIX + "endpoint"), properties.get(NATIVE_OSS_PREFIX + "region"),
                Map.of(), options);
    }

    static String externalRevisionScope(Connection connection, SourceCatalogDeployment deployment, String datasetUri)
            throws SQLException {
        requireCurrentExternal(connection, deployment, datasetUri);
        return datasetUri.startsWith("oss://") ? externalOssRevisionScope(connection, deployment, datasetUri)
                : s3RevisionLocation(connection, deployment, datasetUri, ExternalLanceObservation.PROFILE)
                        .revisionScopeSha256();
    }

    /** The metadata-only host observes literal objects in the configured distinct root, not a managed table. */
    static String externalMetadataRevisionScope(Connection connection, SourceCatalogDeployment deployment,
            String externalRoot, String metadataUri) throws SQLException {
        requireCurrentExternal(connection, deployment, metadataUri);
        if (StorageObjectScope.requireRemoteProvider(externalRoot) == StorageType.S3) {
            StorageObjectScope.object("s3", externalRoot, metadataUri);
            return s3RevisionLocation(connection, deployment, externalRoot, JdbcExternalTableMetadata.PROFILE)
                    .revisionScopeSha256();
        }
        StorageObjectScope.object("oss", externalRoot, metadataUri);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(declaration.properties());
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, externalRoot,
                route.endpoint(), route.region(), Map.of(), route.options()).revisionScopeSha256();
    }

    private static String externalOssRevisionScope(Connection connection, SourceCatalogDeployment deployment,
            String datasetUri) throws SQLException {
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(connection, deployment);
        if (!"lance".equals(declaration.provider())) {
            throw new SecurityException("External OSS observation requires its Lance catalog");
        }
        // External routing is independent of the managed warehouse. Reuse the canonical OSS
        // routing validator on this isolated property view rather than enabling Native OSS.
        var route = new HashMap<String, String>();
        declaration.properties().forEach((key, value) -> {
            if (key.startsWith(EXTERNAL_OSS_PREFIX)) {
                route.put(NATIVE_OSS_PREFIX + key.substring(EXTERNAL_OSS_PREFIX.length()), value);
            }
        });
        return ossRevisionLocation(ExternalLanceObservation.PROFILE, route, datasetUri).revisionScopeSha256();
    }

    private static ObjectLocation ossRevisionLocation(String profile, Map<String, String> route, String datasetUri) {
        CatalogStorageRoutingContract.requireOssRouting(route);
        var mode = CatalogStorageRoutingContract.ossAddressing(route);
        return ObjectLocation.forRoot(profile, StorageType.OSS, datasetUri,
                route.get(NATIVE_OSS_PREFIX + "endpoint"), route.get(NATIVE_OSS_PREFIX + "region"), Map.of(),
                Map.of("path-style-access", Boolean.toString(mode.pathStyle()),
                        StorageAddressingMode.OPTION, mode.literal()));
    }

    private static ObjectLocation s3RevisionLocation(Connection connection, SourceCatalogDeployment deployment,
            String datasetUri, String profile) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT properties->>'native.storage.s3.endpoint',
                       properties->>'native.storage.s3.region',
                       properties->>'native.storage.s3.path-style-access',
                       properties->>'native.storage.s3.tls-enabled'
                FROM catalog_definitions
                WHERE name=? AND incarnation_id=? AND revision=? AND state='ACTIVE' FOR SHARE
                """)) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setLong(3, deployment.revision());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SecurityException("Managed source storage deployment is absent");
                String endpoint = literal(result.getString(1));
                String region = literal(result.getString(2));
                String pathStyle = literal(result.getString(3));
                String tls = literal(result.getString(4));
                var origin = URI.create(endpoint);
                if (!java.util.Set.of("true", "false").contains(pathStyle)
                        || !java.util.Set.of("true", "false").contains(tls)
                        || !("true".equals(tls) ? "https" : "http").equals(origin.getScheme())
                        || origin.getHost() == null || origin.getUserInfo() != null
                        || origin.getQuery() != null || origin.getFragment() != null
                        || (origin.getPath() != null && !java.util.Set.of("", "/").contains(origin.getPath()))) {
                    throw new SecurityException("Managed source requires explicit immutable S3 routing");
                }
                return ObjectLocation.forRoot(profile, StorageType.S3,
                        datasetUri, endpoint, region, Map.of(), Map.of("path-style-access", pathStyle));
            }
        }
    }

    static void requireCurrentScope(Connection connection, SourceCatalogDeployment deployment, String datasetUri,
            String scope) throws SQLException {
        if (!scope.isEmpty() && !scope.equals(exactRevisionScope(connection, deployment, datasetUri))) {
            throw new SecurityException("Managed source storage route differs from its accepted original scope");
        }
    }

    private static String literal(String value) {
        if (value == null || value.isBlank() || value.contains("${") || value.length() > MAX_NAMESPACE_LENGTH) {
            throw new SecurityException("Managed source requires explicit immutable S3 routing");
        }
        return value;
    }

    /** External reads require a distinct explicitly configured root, not the managed warehouse. */
    static void requireCurrentExternal(Connection connection, SourceCatalogDeployment deployment, String datasetUri)
        throws SQLException {
        try (var statement = connection.prepareStatement("SELECT properties->>'warehouse', "
            + "properties->>'external_read_root' FROM catalog_definitions "
            + "WHERE name=? AND incarnation_id=? AND revision=? AND state='ACTIVE' FOR SHARE")) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setLong(3, deployment.revision());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new SecurityException("Current external source deployment is unavailable");
                var managed = externalLocation(result.getString(1));
                var external = externalLocation(result.getString(2));
                var dataset = externalLocation(datasetUri);
                if ((sameStorage(managed, external)
                        && (managed.path().startsWith(external.path()) || external.path().startsWith(managed.path())))
                        || !sameStorage(external, dataset) || dataset.path().equals(external.path())
                        || !dataset.path().startsWith(external.path())) {
                    throw new SecurityException("External dataset must be in a distinct configured read-only root");
                }
            }
        }
    }

    private static boolean sameStorage(Location left, Location right) {
        return left.kind().equals(right.kind()) && Objects.equals(left.authority(), right.authority());
    }

    private static Location externalLocation(String value) {
        if (value != null && value.startsWith("oss://")) {
            var uri = StorageObjectScope.canonical("oss", value);
            return new Location("oss", uri.getHost(), Path.of(uri.getPath()));
        }
        return location(value);
    }

    private static Location location(String value) {
        if (value == null || value.isBlank() || value.length() > MAX_NAMESPACE_LENGTH || value.contains("%")
            || value.contains("\\") || value.contains("?") || value.contains("#")) {
            throw new SecurityException("Source catalog needs an explicit canonical storage namespace");
        }
        var uri = URI.create(value);
        if (uri.getScheme() == null) return local(Path.of(value));
        if ("file".equals(uri.getScheme()) && uri.getAuthority() == null && value.startsWith("file:///")) {
            return local(Path.of(uri));
        }
        return remote(uri);
    }

    private static Location remote(URI uri) {
        if (!"s3".equals(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
            || uri.getPort() != -1 || !uri.normalize().equals(uri)) {
            throw new SecurityException("Unsupported or noncanonical source storage namespace");
        }
        var path = Path.of(uri.getPath().isEmpty() ? "/" : uri.getPath());
        if (!path.isAbsolute() || !path.normalize().equals(path)) {
            throw new SecurityException("Source namespace traverses paths");
        }
        return new Location("s3", uri.getHost(), path);
    }

    private static Location local(Path path) {
        if (!path.isAbsolute() || !path.normalize().equals(path)) {
            throw new SecurityException("Source namespace traverses paths");
        }
        return new Location("file", null, path);
    }
    private record Location(String kind, String authority, Path path) {}
}
