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
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

/** One service owner's exact configured original object routes; no second durable authority or credential fallback. */
final class BackupProviderRoutes implements AutoCloseable {
    record Scope(StorageType provider, String sha256) {}

    private final MetaBackupObjectProvider primary;
    private final Map<Scope, MetaBackupObjectProvider> exact;
    private final List<MetaBackupObjectProvider> owned;
    private final Set<Scope> retentionExtensionScopes;
    private final Set<Scope> receiptIndexWriteScopes;

    static BackupProviderRoutes open(MetaBackupObjectProvider primary, List<ObjectLocation> locations,
            long maxBytes, java.time.Duration maximumInitialRetention, ScheduledExecutorService cancellation,
            Set<Scope> retentionExtensionScopes, Set<Scope> receiptIndexWriteScopes) {
        if (locations.size() > 128) {
            throw new IllegalArgumentException("Too many captured backup routes");
        }
        var providers = new ArrayList<MetaBackupObjectProvider>();
        try {
            for (var location : locations) {
                providers.add(receiptIndexWriteScopes.contains(scope(location))
                        ? MetaBackupObjectProvider.open(location, maxBytes, maximumInitialRetention, cancellation)
                        : MetaBackupObjectProvider.openReadOnly(location, maxBytes, cancellation));
            }
            return new BackupProviderRoutes(primary, providers, retentionExtensionScopes, receiptIndexWriteScopes);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, providers.stream().map(p -> (Runnable) p::close).toArray(Runnable[]::new));
            throw failure;
        }
    }

    BackupProviderRoutes(MetaBackupObjectProvider primary, List<MetaBackupObjectProvider> additional,
            Set<Scope> retentionExtensionScopes, Set<Scope> receiptIndexWriteScopes) {
        if (primary.readOnly() || additional.size() > 128) {
            throw new IllegalArgumentException("Invalid explicit backup/captured provider roster");
        }
        var routes = new HashMap<Scope, MetaBackupObjectProvider>();
        routes.put(scope(primary), primary);
        for (var provider : additional) {
            if (provider.readOnly() == receiptIndexWriteScopes.contains(scope(provider))
                    || routes.putIfAbsent(scope(provider), provider) != null) {
                throw new IllegalArgumentException("Duplicate or mismatched explicit archive write owner route");
            }
        }
        this.primary = primary;
        exact = Map.copyOf(routes);
        owned = List.copyOf(additional);
        this.retentionExtensionScopes = Set.copyOf(retentionExtensionScopes);
        this.receiptIndexWriteScopes = Set.copyOf(receiptIndexWriteScopes);
        if (!exact.keySet().containsAll(this.retentionExtensionScopes)
                || !exact.keySet().containsAll(this.receiptIndexWriteScopes)) {
            throw new IllegalArgumentException("Archive operation opt-in must name an existing exact provider route");
        }
    }

    void requirePrimary(MetaBackupObjectProvider expected) {
        if (primary != expected) {
            throw new IllegalArgumentException("Captured roster must share the actual primary owner");
        }
    }

    static Scope scope(ObjectLocation location) {
        return new Scope(location.profile().type(), location.revisionScopeSha256());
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

    /** Local explicit ordinary receipt/index writer selection; never root admission. */
    MetaBackupObjectProvider selectOrdinaryWrite(ExactObjectRevision.Target target) {
        var scope = new Scope(target.provider(), target.scopeSha256());
        if (!receiptIndexWriteScopes.contains(scope)) {
            throw Status.PERMISSION_DENIED.withDescription("Exact scope has no configured receipt/index write owner")
                    .asRuntimeException();
        }
        var selected = exact.get(scope);
        if (selected == null || selected.readOnly()) {
            throw Status.UNAVAILABLE.withDescription("Exact configured archive writer unavailable")
                    .asRuntimeException();
        }
        selected.preflight(target);
        return selected;
    }

    /** Known original ACK verification is read-only and survives local write permission narrowing. */
    MetaBackupObjectProvider selectOrdinaryVerification(ExactObjectRevision original) {
        var selected = exact.get(new Scope(original.provider(), original.scopeSha256()));
        if (selected == null) {
            throw Status.UNAVAILABLE.withDescription("Exact configured archive verification route unavailable")
                    .asRuntimeException();
        }
        selected.preflightRead(original);
        return selected;
    }

    /** Only the dedicated admitted COMPLIANCE extension, never arbitrary content write. */
    CoverageAccess selectCoverageExtension(ExactObjectRevision revision) {
        var scope = new Scope(revision.provider(), revision.scopeSha256());
        if (!retentionExtensionScopes.contains(scope)) {
            throw Status.PERMISSION_DENIED.withDescription("Exact scope has no configured retention extension")
                    .asRuntimeException();
        }
        var provider = exact.get(scope);
        if (provider == null) throw new IllegalStateException("Configured coverage extension route unavailable");
        provider.preflightRead(revision);
        return new CoverageAccess(provider);
    }

    static final class CoverageAccess {
        private final MetaBackupObjectProvider provider;

        private CoverageAccess(MetaBackupObjectProvider provider) { this.provider = provider; }

        MetaBackupObjectProvider.Verification extend(ExactObjectRevision revision, String digest,
                Instant priorRequired, Instant required, MetaCallDeadline deadline) throws IOException {
            return provider.extendCoverageRetention(revision, digest, priorRequired, required, deadline);
        }

        MetaBackupObjectProvider.Verification reconcile(ExactObjectRevision revision, String digest,
                Instant required, MetaCallDeadline deadline) throws IOException {
            return provider.reconcileCoverageRetention(revision, digest, required, deadline);
        }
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
