package org.pangrova.connector.iceberg;

import org.apache.iceberg.io.FileInfo;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.file.StorageObjectScope;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;

/** Projects shared provider pages into Iceberg's FileIO contract, without SDK-specific listing logic. */
final class IcebergObjectListing implements AutoCloseable, Serializable {
    private static final long serialVersionUID = 1L;
    private static final int PAGE_SIZE = 1000;
    private static final int MAX_PAGES = 10_000;
    private static final int MAX_TOKEN_LENGTH = 8192;

    private final String scheme;
    private final String root;
    private final String bucket;
    private final String base;
    private final String endpoint;
    private final String region;
    private final Map<String, String> credentials;
    private final Map<String, String> options;
    private transient ObjectStoreAccessorProvider owner;
    private transient ObjectStoreAccessor accessor;
    private transient ObjectLocation location;
    private transient boolean closed;

    IcebergObjectListing(String warehouse, StorageProfile profile) {
        scheme = profile.type().name().toLowerCase(Locale.ROOT);
        root = StorageObjectScope.directory(scheme, warehouse, warehouse);
        var uri = StorageObjectScope.canonical(scheme, root);
        bucket = uri.getAuthority();
        base = uri.getPath().substring(1).replaceAll("/+$", "");
        if (!bucket.equals(profile.bucket()) || !base.equals(profile.prefix())) {
            throw new IllegalArgumentException("Iceberg listing profile differs from its warehouse");
        }
        endpoint = profile.endpoint();
        region = profile.region();
        credentials = profile.credentials();
        options = profile.options();
    }

    /** Transfers the supplied provider, closing it if installing the exact profile fails. */
    IcebergObjectListing(String warehouse, StorageProfile profile, ObjectStoreAccessorProvider supplied) {
        this(warehouse, profile);
        install(supplied);
    }

    Iterable<FileInfo> list(String prefix) {
        String directory = StorageObjectScope.directory(scheme, root, prefix);
        String relative = directory.substring(root.length()).replaceAll("/+$", "");
        synchronized (this) {
            requireOpen();
        }
        return () -> new Pages(directory, relative);
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("Iceberg object listing is closed");
    }

    private StorageProfile profile() {
        return new StorageProfile("iceberg-warehouse", StorageType.valueOf(scheme.toUpperCase(Locale.ROOT)),
                bucket, base, endpoint, region, credentials, options);
    }

    private void install(ObjectStoreAccessorProvider provider) {
        var type = StorageType.valueOf(scheme.toUpperCase(Locale.ROOT));
        try {
            if (provider.storageType() != type) throw new IllegalArgumentException("Wrong scoped listing provider");
            var profile = profile();
            var resolved = provider.accessor(profile);
            if (resolved.storageType() != type) throw new IllegalStateException("Wrong scoped listing accessor");
            location = new ObjectLocation(profile, base);
            accessor = resolved;
            owner = provider;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, provider);
            throw failure;
        }
    }

    private synchronized FileListing page(String relative, String token) {
        requireOpen();
        if (accessor == null) {
            install(ObjectStoreProviders.openExplicit(profile()));
        }
        return accessor.list(location, relative, token, PAGE_SIZE);
    }

    @Override
    public synchronized void close() {
        closed = true;
        // The owner keeps failed retirement observable on repeated calls.
        if (owner != null) owner.close();
    }

    private final class Pages implements Iterator<FileInfo> {
        private final String directory;
        private final String relative;
        private final HashSet<String> seenTokens = new HashSet<>();
        private Iterator<FileInfo> current = List.<FileInfo>of().iterator();
        private String token;
        private boolean done;
        private int pageCount;

        private Pages(String directory, String relative) {
            this.directory = directory;
            this.relative = relative;
        }

        @Override
        public boolean hasNext() {
            synchronized (IcebergObjectListing.this) {
                requireOpen();
            }
            while (!current.hasNext() && !done) load();
            return current.hasNext();
        }

        private void load() {
            if (++pageCount > MAX_PAGES) throw new IllegalStateException("Iceberg bounded listing page limit reached");
            var page = page(relative, token);
            if (page.files().size() > PAGE_SIZE) throw new IllegalStateException("Iceberg listing page limit exceeded");
            var converted = new ArrayList<FileInfo>();
            for (var file : page.files()) {
                String uri = root + file.path();
                if (!uri.startsWith(directory) || uri.equals(directory)) {
                    throw new IllegalStateException("Iceberg listing escaped its exact directory");
                }
                StorageObjectScope.object(scheme, root, uri);
                converted.add(new FileInfo(uri, file.size(), file.lastModified().toEpochMilli()));
            }
            String next = page.nextPageToken();
            if (next != null && (next.isBlank() || next.length() > MAX_TOKEN_LENGTH || !seenTokens.add(next))) {
                throw new IllegalStateException("Iceberg listing continuation made no progress");
            }
            current = converted.iterator();
            token = next;
            done = next == null;
        }

        @Override
        public FileInfo next() {
            if (!hasNext()) throw new NoSuchElementException();
            return current.next();
        }
    }
}
