package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.LocationUtil;
import org.pangrova.common.file.StorageObjectScope;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;

/** Ordinary SDK file placement within the original table root; issued object paths are not planned here. */
final class IcebergOrdinaryDataLocations {
    private IcebergOrdinaryDataLocations() {}

    static String newLocation(Table table, String filename) {
        return newLocation(table, PartitionSpec.unpartitioned(), null, filename);
    }

    static String newLocation(Table table, PartitionSpec spec, StructLike partition, String filename) {
        var provider = table.locationProvider();
        String root = table.location();
        String original = LocationUtil.stripTrailingSlash(root) + "/data/" + filename;
        String selected = provider.newDataLocation(filename);
        // Preserve the established default flat layout (partition identity remains in Iceberg metadata).
        // Explicit SDK data placement/distribution uses the real partition tuple, not the displayed row.
        if (original.equals(selected)) {
            return selected;
        }
        if (!spec.isUnpartitioned()) {
            selected = provider.newDataLocation(spec, partition, filename);
        }
        requireSameTableRoot(root, selected);
        return selected;
    }

    private static void requireSameTableRoot(String root, String selected) {
        Path localRoot = localPath(root);
        if (localRoot != null) {
            Path localSelected = localPath(selected);
            if (localSelected == null) {
                throw outsideTable();
            }
            requireLocalChild(localRoot, localSelected);
            return;
        }
        String scheme = URI.create(root).getScheme();
        // The existing exact provider-object contract is not expanded by SDK file placement.
        StorageObjectScope.object(scheme, root, selected);
    }

    private static Path localPath(String location) {
        if (location.startsWith("/")) {
            return Path.of(location);
        }
        var uri = URI.create(location);
        return "file".equalsIgnoreCase(uri.getScheme()) && uri.getAuthority() == null
                ? Path.of(uri) : null;
    }

    private static void requireLocalChild(Path root, Path selected) {
        try {
            Path original = root.toFile().getCanonicalFile().toPath();
            Path target = selected.toFile().getCanonicalFile().toPath();
            if (target.equals(original) || !target.startsWith(original)) {
                throw outsideTable();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot resolve ordinary Iceberg SDK file placement", failure);
        }
    }

    private static IllegalArgumentException outsideTable() {
        return new IllegalArgumentException("Ordinary Iceberg SDK data placement differs from the table root");
    }
}
