package org.pangrova.server.meta.backup;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Dedicated original SDK owner. Package-private: only the authenticated service may enter
 * a PUT after the root's exclusive durable admission, or read its exact authorized revision.
 * This class keeps no reservation, operation or receipt ledger.
 */
final class MetaBackupObjectProvider implements AutoCloseable {
    private static final int CHUNK_BYTES = 64 * 1024;
    private final ObjectStoreAccessorProvider provider;
    private final ObjectStoreAccessor accessor;
    private final ObjectLocation location;
    private final long maxObjectBytes;
    private final boolean writeScope;
    private final Duration maximumInitialRetention;
    private final ScheduledExecutorService cancellation;

    static MetaBackupObjectProvider open(ObjectLocation location, long maxObjectBytes,
            Duration maximumInitialRetention, ScheduledExecutorService cancellation) {
        return open(location, maxObjectBytes, maximumInitialRetention, cancellation, true);
    }

    static MetaBackupObjectProvider openReadOnly(ObjectLocation location, long maxObjectBytes,
            ScheduledExecutorService cancellation) {
        return open(location, maxObjectBytes, Duration.ZERO, cancellation, false);
    }

    private static MetaBackupObjectProvider open(ObjectLocation location, long maxObjectBytes,
            Duration maximumInitialRetention, ScheduledExecutorService cancellation, boolean writeScope) {
        var provider = ObjectStoreProviders.openExplicit(location.profile());
        try {
            return new MetaBackupObjectProvider(provider, location, maxObjectBytes, maximumInitialRetention,
                    cancellation, writeScope);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, provider);
            throw failure;
        }
    }

    MetaBackupObjectProvider(ObjectStoreAccessorProvider provider, ObjectLocation location,
            long maxObjectBytes, Duration maximumInitialRetention, ScheduledExecutorService cancellation,
            boolean writeScope) {
        this.provider = Objects.requireNonNull(provider);
        this.location = Objects.requireNonNull(location);
        this.cancellation = Objects.requireNonNull(cancellation);
        if (maxObjectBytes <= 0 || location.baseKey().isEmpty()
                || provider.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Invalid explicit backup object provider configuration");
        }
        this.maxObjectBytes = maxObjectBytes;
        this.writeScope = writeScope;
        this.maximumInitialRetention = Objects.requireNonNull(maximumInitialRetention);
        if (writeScope && (maximumInitialRetention.isNegative() || maximumInitialRetention.isZero())
                || !writeScope && !maximumInitialRetention.isZero()) {
            throw new IllegalArgumentException("Invalid original route retention qualification");
        }
        accessor = provider.accessor(location.profile());
        if (!accessor.supportsExactVersionReads() || writeScope && !accessor.supportsReservedPut(location)) {
            throw new IllegalArgumentException("Provider does not implement exact reserved immutable object transfer");
        }
    }

    /** Pure local target validation, no provider I/O or reservation authority. */
    void preflight(ExactObjectRevision.Target target) {
        Objects.requireNonNull(target);
        if (!writeScope) {
            throw new IllegalStateException("Captured archive accessor cannot reserve or write an object");
        }
        if (target.sizeBytes() > maxObjectBytes || target.sizeBytes() <= 0
                || target.provider() != accessor.storageType()
                || !Sha256Digests.equalSha256(target.scopeSha256(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Backup target does not match the bounded configured route");
        }
        var prefix = location.baseKey() + "/";
        if (!target.objectKey().startsWith(prefix)) {
            throw new IllegalArgumentException("Backup target is outside its original scoped prefix");
        }
        String relative = target.objectKey().substring(prefix.length());
        if (!target.equals(accessor.requireReservedPutTarget(location, relative, target.sizeBytes()))) {
            throw new IllegalArgumentException("Backup target differs from original provider preflight");
        }
    }

    record InitialRetention(ObjectStoreAccessor.DefaultComplianceRetention observation, Instant explicitThrough) {}

    /** Current read-only default before START and again before durable exclusive admission. */
    InitialRetention preflightRetention(ExactObjectRevision.Target target, Instant requiredThrough,
            Instant latestCreation, MetaCallDeadline deadline) {
        preflight(target);
        deadline.requireLive();
        var observed = accessor.requireDefaultComplianceRetention(location, requiredThrough, duration(deadline));
        // Explicit fixed retention must not shorten the qualified bucket default,
        // even at the latest possible creation within this bounded call.
        var defaultEnd = latestCreation.plus(observed.maximumDefaultDuration());
        var requested = defaultEnd.isAfter(requiredThrough) ? defaultEnd : requiredThrough;
        var rounded = requested.getNano() == 0 ? requested
                : requested.truncatedTo(java.time.temporal.ChronoUnit.SECONDS).plusSeconds(1);
        if (latestCreation.isBefore(observed.observedAt())
                || rounded.isAfter(observed.observedAt().plus(maximumInitialRetention))) {
            throw new IllegalArgumentException(
                    "Original retention horizon exceeds explicit qualified provider maximum");
        }
        deadline.requireLive();
        return new InitialRetention(observed, rounded);
    }

    /** Exactly one SDK PUT and only its original acknowledged revision. No verification here. */
    ExactObjectRevision putAdmitted(ExactObjectRevision.Target target, InputStream staged,
            InitialRetention retention, MetaCallDeadline deadline) throws IOException {
        preflight(target);
        String relative = target.objectKey().substring(location.baseKey().length() + 1);
        var receipt = accessor.putReservedComplianceRevision(location, relative, staged, target.sizeBytes(),
                "application/octet-stream", retention.explicitThrough(), duration(deadline));
        deadline.requireLive();
        if (!target.acknowledged(receipt.versionId()).equals(receipt)) {
            throw new IOException("Provider acknowledgement differs from the exact original target");
        }
        return receipt;
    }

    record Verification(String sha256, Instant observedAt, Instant retainedThrough) {}

    /** Only after the root persisted original ACK: exact version, encryption, whole bytes and fixed retention. */
    Verification verifyAcknowledged(ExactObjectRevision receipt, String expectedDigest, Instant requiredThrough,
            MetaCallDeadline deadline) throws IOException {
        preflightRead(receipt);
        Sha256Digests.requireSha256(expectedDigest, "backup content digest");
        accessor.statReservedRevision(location, receipt, duration(deadline));
        String observed = read(receipt, 0, receipt.sizeBytes(), deadline, ignored -> {}, (offset, data, count) -> {});
        if (!Sha256Digests.equalSha256(expectedDigest, observed)) {
            throw new IOException("Original immutable backup content digest differs");
        }
        Instant retained = accessor.requireImmutableRetentionThrough(location, receipt, requiredThrough,
                duration(deadline));
        deadline.requireLive();
        if (retained.isBefore(requiredThrough)) throw new IOException("Original fixed retention not satisfied");
        return new Verification(observed, Instant.now(), retained);
    }

    String routeScopeSha256() { return location.revisionScopeSha256(); }
    org.pangrova.common.enums.StorageType routeProvider() { return accessor.storageType(); }
    boolean readOnly() { return !writeScope; }

    void preflightRead(ExactObjectRevision receipt) {
        if (writeScope) {
            preflight(target(receipt));
            return;
        }
        if (receipt.sizeBytes() <= 0 || receipt.sizeBytes() > maxObjectBytes) {
            throw new IllegalArgumentException("Captured revision exceeds its configured bound");
        }
        location.requireRevisionPath(accessor.storageType(), receipt);
    }

    /** Called only after this exact extension acquired the original one-use root admission. */
    Verification extendCoverageRetention(ExactObjectRevision receipt, String expectedDigest, Instant priorRetained,
            Instant required, MetaCallDeadline deadline) throws IOException {
        // Verify exact immutable bytes before an admitted physical mutation. The SDK itself
        // independently rechecks version/encryption and prior active COMPLIANCE immediately before PUT.
        var prior = reconcileCoverageRetention(receipt, expectedDigest, priorRetained, deadline);
        if (!prior.retainedThrough().isAfter(Instant.now())) {
            throw new IOException("Original compliance retention elapsed");
        }
        // Already covers the new commitment: do not enter a provider PUT.
        if (!prior.retainedThrough().isBefore(required)) return prior;
        Instant retained = accessor.extendImmutableRetentionThrough(location, receipt, priorRetained,
                required, duration(deadline));
        deadline.requireLive();
        if (retained.isBefore(required) || retained.isBefore(prior.retainedThrough())) {
            throw new IOException("Original fixed coverage retention regressed");
        }
        var readback = reconcileCoverageRetention(receipt, expectedDigest, required, deadline);
        if (readback.retainedThrough().isBefore(retained)) {
            throw new IOException("Original fixed coverage retention regressed after acknowledged extension");
        }
        return readback;
    }

    /** No retention PUT in reconciliation, even after a lost original extension acknowledgement. */
    Verification reconcileCoverageRetention(ExactObjectRevision receipt, String expectedDigest, Instant required,
            MetaCallDeadline deadline) throws IOException {
        preflightRead(receipt);
        Sha256Digests.requireSha256(expectedDigest, "coverage content digest");
        accessor.statReservedRevision(location, receipt, duration(deadline));
        var proof = readWithRetentionChecks(receipt, 0, receipt.sizeBytes(), required, deadline,
                ignored -> {}, (offset, data, count) -> {});
        if (!Sha256Digests.equalSha256(expectedDigest, proof.sha256())) {
            throw new IOException("Original immutable coverage content digest differs");
        }
        return proof;
    }

    /** Fixed-retention-only observation: exact SDK version stat/COMPLIANCE, no payload GET. */
    Verification fixedRetention(ExactObjectRevision receipt, Instant requiredThrough, MetaCallDeadline deadline)
            throws IOException {
        preflightRead(receipt);
        accessor.statReservedRevision(location, receipt, duration(deadline));
        Instant retained = accessor.requireImmutableRetentionThrough(location, receipt, requiredThrough,
                duration(deadline));
        deadline.requireLive();
        if (retained.isBefore(requiredThrough)) {
            throw new IOException("Original fixed retention not satisfied");
        }
        return new Verification(java.util.HexFormat.of().formatHex(Sha256Digests.sha256().digest()),
                Instant.now(), retained);
    }

    /** A bounded exact historical stream: provider must independently prove current immutable retention. */
    Verification readRetained(ExactObjectRevision receipt, long offset, long length, Instant requiredThrough,
            MetaCallDeadline deadline, java.util.function.Consumer<InputStream> opened, ChunkConsumer consumer)
            throws IOException {
        preflightRead(receipt);
        requireRange(receipt, offset, length);
        if (!writeScope) {
            accessor.statReservedRevision(location, receipt, duration(deadline));
        }
        return readWithRetentionChecks(receipt, offset, length, requiredThrough, deadline, opened, consumer);
    }

    // Coverage reconciliation checks the reserved revision on every route.
    // Ordinary range reads require that extra stat only on read-only routes.
    private Verification readWithRetentionChecks(ExactObjectRevision receipt, long offset, long length,
            Instant requiredThrough, MetaCallDeadline deadline, java.util.function.Consumer<InputStream> opened,
            ChunkConsumer consumer) throws IOException {
        Instant retained = accessor.requireImmutableRetentionThrough(location, receipt, requiredThrough,
                duration(deadline));
        if (retained.isBefore(requiredThrough)) throw new IOException("Original fixed retention not satisfied");
        String observed = read(receipt, offset, length, deadline, opened, consumer);
        // Exact version retention must still be independently observed after the
        // original physical range stream closed, before terminal proof can escape.
        Instant retainedAfterRead = accessor.requireImmutableRetentionThrough(location, receipt, requiredThrough,
                duration(deadline));
        deadline.requireLive();
        if (retainedAfterRead.isBefore(requiredThrough) || retainedAfterRead.isBefore(retained)) {
            throw new IOException("Original fixed retention regressed during read");
        }
        return new Verification(observed, Instant.now(), retainedAfterRead);
    }

    @FunctionalInterface
    interface ChunkConsumer {
        void accept(long offset, byte[] data, int length) throws IOException;
    }

    private String read(ExactObjectRevision receipt, long offset, long length, MetaCallDeadline deadline,
            java.util.function.Consumer<InputStream> opened, ChunkConsumer consumer) throws IOException {
        requireRange(receipt, offset, length);
        var digest = Sha256Digests.sha256();
        try (var body = accessor.openRevisionRange(location, receipt, offset, length, duration(deadline))) {
            opened.accept(body);
            // Actual ExactObjectReadStream close aborts the original provider socket and joins
            // its sole terminal action. No Future cancellation stands in for provider release.
            var cancelled = new java.util.concurrent.atomic.AtomicReference<IOException>();
            var timeout = cancellation.schedule(() -> {
                try {
                    body.close();
                } catch (IOException failure) {
                    cancelled.set(failure);
                }
            }, deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            try {
                long cursor = offset;
                byte[] buffer = new byte[CHUNK_BYTES];
                long remaining = length;
                while (remaining > 0) {
                    deadline.requireLive();
                    int read = body.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                    if (read <= 0) throw new IOException("Exact backup range ended early");
                    deadline.requireLive();
                    digest.update(buffer, 0, read);
                    consumer.accept(cursor, buffer, read);
                    cursor += read;
                    remaining -= read;
                }
                if (body.read() != -1) throw new IOException("Exact backup range exceeded its original length");
                deadline.requireLive();
                if (cancelled.get() != null) throw cancelled.get();
            } finally {
                timeout.cancel(false);
            }
        }
        deadline.requireLive();
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static void requireRange(ExactObjectRevision receipt, long offset, long length) {
        if (offset < 0 || offset > receipt.sizeBytes() || length < 0 || length > receipt.sizeBytes() - offset) {
            throw new IllegalArgumentException("Backup range is outside its exact original revision");
        }
    }

    private static ExactObjectRevision.Target target(ExactObjectRevision receipt) {
        return new ExactObjectRevision.Target(receipt.provider(), receipt.scopeSha256(), receipt.objectKey(),
                receipt.sizeBytes());
    }

    private static Duration duration(MetaCallDeadline deadline) {
        return Duration.ofNanos(deadline.remainingNanos());
    }

    @Override public void close() { provider.close(); }
}
