package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.metastore.client.SourceObjectTransfer.Phase;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;

/** One reserved object transfer on the enrolled source frame route. Domains own names and payloads. */
record MetaSourceObjects(ObjectLocation location, ObjectStoreAccessorProvider provider) {
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(5);

    MetaSourceObjects {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(provider, "provider");
        if (location.profile().type() != provider.storageType()) {
            throw new IllegalArgumentException("Source object provider differs from the selected route");
        }
    }

    record Prepared(String path, ExactObjectRevision.Target target, String digest, byte[] bytes) {
        Prepared {
            bytes = bytes.clone();
            if (target.sizeBytes() != bytes.length || !Sha256Digests.sha256Hex(bytes).equals(digest)) {
                throw new IllegalArgumentException("Original source object differs from its target");
            }
        }

        @Override public byte[] bytes() { return bytes.clone(); }
    }

    Prepared prepare(String path, byte[] bytes, String digest, int limit) throws IOException {
        if (bytes.length == 0 || bytes.length > limit) throw new IOException("Invalid source object size");
        var accessor = provider.accessor(location.profile());
        if (!accessor.supportsReservedPut(location) || !accessor.supportsExactVersionReads()) {
            throw new IOException("Source storage requires versioned reserved writes and reads");
        }
        var intent = ReservedObjectTransfer.preflight(accessor, location, path, bytes.length, digest);
        return new Prepared(path, intent.target(), digest, bytes);
    }

    byte[] read(ExactObjectRevision original, String digest, int limit,
            MetaCallDeadline workflow, Runnable requireLive) throws IOException {
        requireLive.run();
        var accessor = provider.accessor(location.profile());
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("source-object-read");
        try {
            return ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original, digest, limit,
                    size -> {
                        if (size != original.sizeBytes()) throw new IllegalStateException("Changed original size");
                    }, () -> Duration.ofNanos(workflow.remainingNanos()), cancellation, requireLive);
        } finally {
            cancellation.shutdownNow();
        }
    }

    <I extends SourceObjectTransfer.TransferIdentity> SourceAuthorityMutationReceipt transfer(
            Prepared prepared, I intent, SourceObjectTransfer<I, ? super Phase> writer,
            SourceObjectTransfer<I, ? super Phase> coordinator, Instant deadline, MetaCallDeadline workflow,
            Runnable requireCurrent) throws IOException {
        return transfer(prepared, intent, writer, coordinator, deadline, workflow, requireCurrent, "application/json");
    }

    <I extends SourceObjectTransfer.TransferIdentity> SourceAuthorityMutationReceipt transfer(
            Prepared prepared, I intent, SourceObjectTransfer<I, ? super Phase> writer,
            SourceObjectTransfer<I, ? super Phase> coordinator, Instant deadline, MetaCallDeadline workflow,
            Runnable requireCurrent, String contentType) throws IOException {
        var proof = transferVerified(prepared, intent, writer, deadline, workflow, requireCurrent, contentType);
        var result = committed(coordinator.mutateOrResolve(intent, proof, deadline, workflow));
        requireCurrent.run();
        return result;
    }

    <I extends SourceObjectTransfer.TransferIdentity> SourceObjectTransfer.Commit transferVerified(
            Prepared prepared, I intent, SourceObjectTransfer<I, ? super Phase> writer,
            Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent) throws IOException {
        return transferVerified(prepared, intent, writer, deadline, workflow, requireCurrent, "application/json");
    }

    private <I extends SourceObjectTransfer.TransferIdentity> SourceObjectTransfer.Commit transferVerified(
            Prepared prepared, I intent, SourceObjectTransfer<I, ? super Phase> writer,
            Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent, String contentType) throws IOException {
        if (!"application/json".equals(contentType) && !"application/octet-stream".equals(contentType)) {
            throw new IllegalArgumentException("Unsupported source object content type");
        }
        requireCurrent.run();
        var started = writer.mutate(intent, new SourceObjectTransfer.Start(), deadline, workflow);
        if (!(started instanceof SourceObjectTransfer.Entered entered)) {
            throw failure(started);
        }
        String proof = entered.claimStart(intent, deadline, workflow);
        requireCurrent.run();
        var original = ReservedObjectTransfer.putOriginal(provider.accessor(location.profile()), location,
                prepared.path(), prepared.target(), new ByteArrayInputStream(prepared.bytes()),
                contentType, Duration.ofNanos(workflow.remainingNanos()));
        // A provider must acknowledge its original even if the foreground lease expired during PUT.
        var custody = MetaCallDeadline.absoluteAfter(ACK_TIMEOUT);
        committed(writer.mutateOrResolve(intent, new SourceObjectTransfer.Ack(proof, original),
                custody, MetaCallDeadline.start(custody, ACK_TIMEOUT)));
        requireCurrent.run();
        if (!prepared.path().equals(location.requireRevisionPath(provider.storageType(), original))
                || !Arrays.equals(prepared.bytes(), read(original, prepared.digest(), prepared.bytes.length,
                        workflow, requireCurrent))) {
            throw new IOException("Source object differs from its reserved original");
        }
        requireCurrent.run();
        committed(writer.mutateOrResolve(intent, new SourceObjectTransfer.Verify(proof, original), deadline, workflow));
        requireCurrent.run();
        return new SourceObjectTransfer.Commit(proof, original);
    }

    static SourceAuthorityMutationReceipt committed(SourceObjectTransfer.MutationResult result) throws IOException {
        if (result instanceof SourceObjectTransfer.Committed committed) return committed.receipt();
        throw failure(result);
    }

    private static IOException failure(SourceObjectTransfer.MutationResult result) {
        if (result instanceof SourceObjectTransfer.Unavailable error && error.reason() == Reason.PERMISSION_DENIED) {
            throw new AccessDeniedException("Source object operation denied");
        }
        var reason = result instanceof SourceObjectTransfer.Unavailable error ? error.reason() : Reason.UNAVAILABLE;
        return new IOException("Source object operation was not confirmed: " + reason);
    }
}
