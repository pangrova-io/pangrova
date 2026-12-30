package org.pangrova.server.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.IcebergNativeMembershipEvidence;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Shared private exact-version proof-store transfer. The invoking coordinator/worker owns its
 * original MRD/SELECT pin.
 */
@Internal
public record IcebergMembershipArchiveReader(
        ObjectLocation proofRoot, ObjectStoreAccessorProvider proofReader, long byteBudget) {
    public IcebergMembershipArchiveReader {
        Objects.requireNonNull(proofRoot);
        Objects.requireNonNull(proofReader);
        if (byteBudget < 1 || byteBudget > 64L * 1024 * 1024 * 1024) {
            throw new IllegalArgumentException("Invalid native Iceberg membership read budget");
        }
    }

    public Optional<Receipt> find(
            IcebergNativeMembershipEvidence evidence,
            String selectedUri,
            Runnable requireSameOriginalAuthorization,
            MetaCallDeadline workflow)
            throws IOException {
        String t=evidence.tableRoot();
        if(!StorageObjectScope.object(URI.create(t).getScheme(),t,selectedUri).equals(selectedUri))throw denied();
        return read(evidence,requireSameOriginalAuthorization,workflow,
                stream -> evidence.find(selectedUri,evidence.exactRevision(),stream,workflow::requireLive));
    }

    /** A separately authorized original write parent, not an object list or a general read grant. */
    public java.util.Map<String,Receipt> original(IcebergNativeMembershipEvidence evidence,long sequence,
            Runnable requireSameOriginalAuthorization,MetaCallDeadline workflow) throws IOException {
        return read(evidence,requireSameOriginalAuthorization,workflow,
                stream -> evidence.original(sequence,evidence.exactRevision(),stream,requireSameOriginalAuthorization));
    }

    @FunctionalInterface private interface Read<T> { T verified(InputStream stream) throws IOException; }
    private <T> T read(IcebergNativeMembershipEvidence evidence,Runnable requireSameOriginalAuthorization,
            MetaCallDeadline workflow,Read<T> decode) throws IOException {
        requireSameOriginalAuthorization.run();
        workflow.requireLive();
        var ns=evidence.namespace();var type=StorageObjectScope.requireRemoteProvider(ns.rootUri());
        var directory=URI.create(ns.rootUri());var revision=evidence.exactRevision();
        if (proofReader.storageType() != type
                || proofRoot.profile().type() != type
                || !directory.getHost().equalsIgnoreCase(proofRoot.profile().bucket())
                || !directory.getPath().substring(1).equals(proofRoot.baseKey())
                || !ns.providerScopeSha256().equals(proofRoot.revisionScopeSha256())
                || revision.sizeBytes() > byteBudget) throw denied();
        var accessor = proofReader.accessor(proofRoot.profile());
        if (accessor.storageType() != type || !accessor.supportsExactVersionReads()) throw denied();
        String path = proofRoot.requireRevisionPath(type, revision);
        var stat =
                accessor.statReservedRevision(
                        proofRoot, revision, Duration.ofNanos(workflow.remainingNanos()));
        if (!path.equals(stat.path())
                || stat.size() != revision.sizeBytes()
                || !revision.versionId().equals(stat.immutableVersionId())) throw denied();
        try (var stream = new VersionStream(accessor, proofRoot, revision, workflow)) {
            var verified = decode.verified(stream);
            // A missing exact member is not trusted until the same complete original archive
            // verifies.
            requireSameOriginalAuthorization.run();
            workflow.requireLive();
            return verified;
        }
    }

    private static SecurityException denied() {
        return new SecurityException(
                "Iceberg native membership is not covered by the selected proof namespace");
    }

    /**
     * One bounded, authenticated provider window at a time, including interruption of blocked
     * bodies.
     */
    private static final class VersionStream extends InputStream {
        private final ObjectStoreAccessor store;
        private final ObjectLocation route;
        private final ExactObjectRevision rev;
        private final MetaCallDeadline workflow;
        private final ScheduledExecutorService timer;
        private final ByteBuffer window;
        private long next;
        private boolean closed;

        VersionStream(
                ObjectStoreAccessor store,
                ObjectLocation route,
                ExactObjectRevision rev,
                MetaCallDeadline workflow) {
            this.store = store;
            this.route = route;
            this.rev = rev;
            this.workflow = workflow;
            window = ByteBuffer.allocate((int) Math.min(rev.sizeBytes(), 1024 * 1024));
            window.limit(0);
            timer = ManagedExecutorFactory.newSingleThreadScheduledExecutor("iceberg-proof-range");
        }

        private boolean availableWindow() throws IOException {
            if (closed) throw new IOException("Native membership stream is closed");
            if (window.hasRemaining()) return true;
            if (next == rev.sizeBytes()) return false;
            int length = (int) Math.min(window.capacity(), rev.sizeBytes() - next);
            window.clear().limit(length);
            int got =
                    ExactObjectRangeTransfer.copyBounded(
                            store,
                            route,
                            rev,
                            next,
                            length,
                            window,
                            () -> Duration.ofNanos(workflow.remainingNanos()),
                            timer,
                            workflow::requireLive);
            if (got != length || window.position() != length)
                throw new IOException("Incomplete original membership window");
            next += length;
            window.flip();
            return true;
        }

        @Override
        public int read() throws IOException {
            return availableWindow() ? Byte.toUnsignedInt(window.get()) : -1;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) return 0;
            if (!availableWindow()) return -1;
            int count = Math.min(length, window.remaining());
            window.get(bytes, offset, count);
            return count;
        }

        @Override
        public void close() {
            closed = true;
            timer.shutdownNow();
        }
    }
}
