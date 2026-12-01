package org.pangrova.file.api.space;

import java.net.URI;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.profile.StorageLocationUri;
import org.pangrova.common.enums.StorageType;

/**
 * Physical key layout for Volumes and Stages inside one storage profile.
 *
 * <p>Managed and internal spaces use their persistent registry root inside
 * the profile's prefix, independent of their current name. External spaces root at the declared
 * location, which must stay inside the profile's prefix. The layout is pure
 * string logic so the same keys are derived on the control and data planes.</p>
 */
@Experimental
public final class FileSpaceLayout {

    private FileSpaceLayout() {
    }

    /** Returns the bucket-relative root for a managed or internal space. */
    public static String managedBaseKey(FileSpace space) {
        if (space.external()) {
            throw new IllegalArgumentException("External spaces do not have a managed storage root");
        }
        return space.managedRoot();
    }

    /**
     * Returns the bucket-relative root for an external space.
     *
     * @throws PangrovaException {@code FILE-0006} when the location escapes the
     *                           profile prefix
     */
    public static String externalBaseKey(FileSpace space, StorageProfile profile) {
        String location = space.location();
        if (profile.type() == StorageType.LOCAL) {
            return localExternalKey(location, profile);
        }
        if (!profile.matchesUrl(location)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "External FILE location is outside profile '" + profile.name() + "'");
        }
        URI uri = StorageLocationUri.parse(location);
        return uri.getRawPath().substring(1);
    }

    private static String localExternalKey(String location, StorageProfile profile) {
        try {
            URI uri = StorageLocationUri.parse(location);
            if (!"file".equalsIgnoreCase(uri.getScheme())) {
                throw new IllegalArgumentException("LOCAL external spaces require a file URI");
            }
            var root = java.nio.file.Path.of(profile.bucket()).toAbsolutePath().normalize();
            var scope = root.resolve(profile.prefix() == null ? "" : profile.prefix()).normalize();
            var target = java.nio.file.Path.of(uri).normalize();
            if (!scope.startsWith(root) || !target.startsWith(scope)) {
                throw new IllegalArgumentException("Location is outside the profile prefix");
            }
            return root.relativize(target).toString().replace(java.io.File.separatorChar, '/');
        } catch (IllegalArgumentException failure) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "Invalid LOCAL external location for profile '" + profile.name() + "'");
        }
    }

    /**
     * Canonicalizes an external declaration without changing provider scope authority.
     * The existing profile still proves the exact bucket, prefix and local root before I/O.
     */
    public static String normalizeLocation(String raw) {
        String value = raw == null ? "" : raw.trim();
        if (value.isEmpty()) return "";
        if (value.indexOf('\\') >= 0 || value.chars().anyMatch(Character::isWhitespace)
                || value.contains("/../") || value.endsWith("/..") || value.endsWith("/.")) {
            throw new IllegalArgumentException("Invalid external FILE location structure");
        }
        URI uri = StorageLocationUri.parse(value);
        boolean local = "file".equalsIgnoreCase(uri.getScheme());
        String path = uri.getRawPath();
        requireAbsolutePath(path, local);
        requireLocationAuthority(uri, local);
        return withoutDirectorySuffix(value, path, local);
    }

    private static void requireAbsolutePath(String path, boolean local) {
        if (path == null || (!path.isEmpty() && !path.startsWith("/")) || (local && path.isEmpty())) {
            throw new IllegalArgumentException("External FILE location requires an absolute storage path");
        }
    }

    private static void requireLocationAuthority(URI uri, boolean local) {
        if (local) {
            try {
                java.nio.file.Path.of(uri);
            } catch (IllegalArgumentException failure) {
                throw new IllegalArgumentException("Invalid LOCAL external FILE location");
            }
        } else if (uri.getHost() == null) {
            throw new IllegalArgumentException("External FILE location requires a provider host");
        }
    }

    private static String withoutDirectorySuffix(String value, String path, boolean local) {
        // Preserve the local filesystem root and existing remote bucket-reservation identity.
        int end = value.length();
        int minimumPathLength = local ? 1 : 0;
        for (int index = path.length(); index > minimumPathLength && path.charAt(index - 1) == '/'; index--) end--;
        return value.substring(0, end);
    }

    /** Exposes only an exact structurally canonical location, never an invalid stored URI or its diagnostic text. */
    public static String metadataLocation(FileSpace space) {
        try {
            String value = normalizeLocation(space.location());
            if (!value.equals(space.location()) || space.external() == value.isEmpty()) {
                throw new IllegalArgumentException("Invalid FILE location declaration");
            }
            return value;
        } catch (IllegalArgumentException failure) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                    "FILE location declaration is not canonical");
        }
    }

    /** Returns the full bucket key for a managed space under a profile. */
    public static String managedKey(FileSpace space, StorageProfile profile) {
        return withPrefix(profile, managedBaseKey(space));
    }

    private static String withPrefix(StorageProfile profile, String key) {
        String root = profile.prefix();
        if (root == null || root.isEmpty()) {
            return key;
        }
        String normalized = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
        return key.isEmpty() ? normalized : normalized + "/" + key;
    }
}
