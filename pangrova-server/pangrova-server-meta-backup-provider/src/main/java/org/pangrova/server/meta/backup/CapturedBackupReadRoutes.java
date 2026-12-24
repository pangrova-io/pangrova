package org.pangrova.server.meta.backup;

import io.grpc.Status;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

/** One service owner's exact configured read-only routes; no second durable authority or credential fallback. */
final class CapturedBackupReadRoutes implements AutoCloseable {
    private record Scope(StorageType provider, String sha256) {}

    private final MetaBackupObjectProvider primary;
    private final Map<Scope, MetaBackupObjectProvider> exact;
    private final List<MetaBackupObjectProvider> owned;

    static CapturedBackupReadRoutes open(MetaBackupObjectProvider primary, List<ObjectLocation> locations,
            long maxBytes, ScheduledExecutorService cancellation) {
        if (locations.size() > 128) {
            throw new IllegalArgumentException("Too many captured backup routes");
        }
        var providers = new ArrayList<MetaBackupObjectProvider>();
        try {
            for (var location : locations) {
                providers.add(MetaBackupObjectProvider.openReadOnly(location, maxBytes, cancellation));
            }
            return new CapturedBackupReadRoutes(primary, providers);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, providers.stream().map(p -> (Runnable) p::close).toArray(Runnable[]::new));
            throw failure;
        }
    }

    CapturedBackupReadRoutes(MetaBackupObjectProvider primary, List<MetaBackupObjectProvider> additional) {
        if (primary.readOnly() || additional.size() > 128) {
            throw new IllegalArgumentException("Invalid explicit backup/captured provider roster");
        }
        var routes = new HashMap<Scope, MetaBackupObjectProvider>();
        routes.put(scope(primary), primary);
        for (var provider : additional) {
            if (!provider.readOnly() || routes.putIfAbsent(scope(provider), provider) != null) {
                throw new IllegalArgumentException("Duplicate or write-capable captured backup route");
            }
        }
        this.primary = primary;
        exact = Map.copyOf(routes);
        owned = List.copyOf(additional);
    }

    void requirePrimary(MetaBackupObjectProvider expected) {
        if (primary != expected) {
            throw new IllegalArgumentException("Captured roster must share the actual primary owner");
        }
    }

    private static Scope scope(MetaBackupObjectProvider provider) {
        return new Scope(provider.routeProvider(), provider.routeScopeSha256());
    }

    ReadAccess select(ExactObjectRevision revision) {
        var provider = exact.get(new Scope(revision.provider(), revision.scopeSha256()));
        if (provider == null) {
            throw Status.UNAVAILABLE.withDescription("Captured archive scope is not explicitly configured")
                    .asRuntimeException();
        }
        provider.preflightRead(revision);
        return new ReadAccess(provider);
    }

    static final class ReadAccess {
        private final MetaBackupObjectProvider provider;

        private ReadAccess(MetaBackupObjectProvider provider) { this.provider = provider; }

        MetaBackupObjectProvider.Verification range(ExactObjectRevision revision, long offset, long length,
                Instant requiredThrough, MetaCallDeadline deadline, Consumer<InputStream> opened,
                MetaBackupObjectProvider.ChunkConsumer consumer) throws IOException {
            return provider.readRetained(revision, offset, length, requiredThrough, deadline, opened, consumer);
        }

        MetaBackupObjectProvider.Verification fixed(ExactObjectRevision revision, Instant requiredThrough,
                MetaCallDeadline deadline) throws IOException {
            return provider.fixedRetention(revision, requiredThrough, deadline);
        }
    }

    @Override public void close() {
        ResourceCloser.closeAll(null, owned.stream().map(p -> (Runnable) p::close).toArray(Runnable[]::new));
    }
}
