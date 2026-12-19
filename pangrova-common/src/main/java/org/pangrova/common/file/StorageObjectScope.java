package org.pangrova.common.file;

import org.pangrova.common.enums.StorageType;

import java.net.URI;
import java.util.Set;
import java.util.Optional;

/** Canonical provider-specific object identities inside a literal warehouse directory. */
public final class StorageObjectScope {
    private static final int MAX_LOCATION_LENGTH = 8192;

    private StorageObjectScope() {}

    /** Select the existing exact remote provider from a literal canonical URI, never translate schemes. */
    public static Optional<StorageType> remoteProvider(String location) {
        if (location == null) return Optional.empty();
        if (location.startsWith("s3://")) {
            canonical("s3", location);
            return Optional.of(StorageType.S3);
        }
        if (location.startsWith("oss://")) {
            canonical("oss", location);
            return Optional.of(StorageType.OSS);
        }
        return Optional.empty();
    }

    /** Require the provider of a canonical remote object namespace. */
    public static StorageType requireRemoteProvider(String location) {
        return remoteProvider(location).orElseThrow(() ->
                new IllegalArgumentException("Exact remote object location requires its original provider"));
    }

    /** Validates a literal S3 or OSS URI without translating between providers. */
    public static URI canonical(String provider, String location) {
        if (provider == null || !Set.of("s3", "oss").contains(provider) || location == null || location.isBlank()
                || location.length() > MAX_LOCATION_LENGTH || location.contains("%")
                || location.contains("\\") || location.contains("?") || location.contains("#")) {
            throw new IllegalArgumentException("Storage location must be a canonical provider object path");
        }
        URI uri = URI.create(location);
        requireCanonicalUri(provider, uri);
        return uri;
    }

    private static void requireCanonicalUri(String provider, URI uri) {
        if (!provider.equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() != -1
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null
                || uri.getPath() == null || !uri.getPath().startsWith("/")
                || uri.getPath().contains("//") || !uri.normalize().equals(uri)) {
            throw new IllegalArgumentException("Storage location must be a canonical provider object path");
        }
    }

    /** Requires warehouse directory itself or an exact child, not a lexical sibling. */
    public static String contained(String provider, String warehouse, String path) {
        URI root = canonical(provider, warehouse);
        URI target = canonical(provider, path);
        String prefix = stripTrailing(root.getPath());
        String selected = stripTrailing(target.getPath());
        if (!root.getAuthority().equals(target.getAuthority())
                || !(selected.equals(prefix) || selected.startsWith(prefix + "/"))) {
            throw new IllegalArgumentException("Storage location is outside its exact scoped warehouse");
        }
        return path;
    }

    /** Requires a file below the warehouse, not the directory itself. */
    public static String object(String provider, String warehouse, String path) {
        String selected = contained(provider, warehouse, path);
        if (stripTrailing(selected).equals(stripTrailing(warehouse)) || selected.endsWith("/")) {
            throw new IllegalArgumentException("Storage location must identify an object below its warehouse");
        }
        return selected;
    }

    /** Normalizes a validated directory prefix to one trailing separator. */
    public static String directory(String provider, String warehouse, String path) {
        return stripTrailing(contained(provider, warehouse, path)) + "/";
    }

    private static String stripTrailing(String value) {
        return value.replaceAll("/+$", "");
    }
}
