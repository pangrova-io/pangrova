package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Map;

/** Checks old immutable source objects against the actual current catalog storage namespace. */
final class JdbcSourceNamespace {
    private static final int MAX_NAMESPACE_LENGTH = 8192;

    private JdbcSourceNamespace() {}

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
        return revisionScope(connection, deployment, datasetUri, AcceptedSourceSnapshot.REVISION_PROFILE);
    }

    static String externalRevisionScope(Connection connection, SourceCatalogDeployment deployment, String datasetUri)
            throws SQLException {
        requireCurrentExternal(connection, deployment, datasetUri);
        return revisionScope(connection, deployment, datasetUri, ExternalLanceObservation.PROFILE);
    }

    private static String revisionScope(Connection connection, SourceCatalogDeployment deployment,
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
                        datasetUri, endpoint, region, Map.of(), Map.of("path-style-access", pathStyle))
                        .revisionScopeSha256();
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
                var managed = location(result.getString(1));
                var external = location(result.getString(2));
                var dataset = location(datasetUri);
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
