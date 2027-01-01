package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.query.statement.CompactionIssuance;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;

/** Separate task-window namespace. Each slot has its own durable START, exact ACK and verified bytes. */
record TaskWindowObjects(ObjectLocation location, ObjectStoreAccessorProvider provider) {
    enum Purpose {
        ROSTER("roster", 64 * 1024),
        PAGE("page", 16 * 1024 * 1024),
        COMPACTION("compaction", CompactionIssuance.MAX_BYTES),
        STAGE("stage", CompactionIssuance.MAX_BYTES - Long.BYTES),
        REPORT("report", CanonicalExecutionDrainReports.MAX_CANONICAL_BYTES);

        private final String tag;
        private final int limit;

        Purpose(String tag, int limit) {
            this.tag = tag;
            this.limit = limit;
        }
    }

    ReservedObjectTransfer.Verified put(TaskWindowCustody custody, String tenant, String query, Purpose purpose,
            byte[] bytes, MetaCallDeadline budget, Runnable requireLive) throws IOException {
        if (location == null || provider == null || provider.storageType() != location.profile().type()
                || bytes.length == 0 || bytes.length > purpose.limit) {
            throw new IOException("Invalid task window original or storage route");
        }
        var accessor = provider.accessor(location.profile());
        if (!accessor.supportsExactVersionReads() || !accessor.supportsReservedPut(location)) {
            throw new IOException("Task window requires an exact versioned storage route");
        }
        String digest = Sha256Digests.sha256Hex(bytes);
        String key = key(tenant, query, purpose, digest);
        var target = ReservedObjectTransfer.preflight(accessor, location, key, bytes.length, digest).target();
        requireLive.run();
        custody.save(purpose.tag + "-start", start(target, digest));
        requireLive.run();
        var revision = ReservedObjectTransfer.putOriginal(accessor, location, key, target,
                new ByteArrayInputStream(bytes), "application/octet-stream", Duration.ofNanos(budget.remainingNanos()));
        custody.save(purpose.tag + "-ack", revision.versionId().getBytes(StandardCharsets.UTF_8));
        return verify(accessor, revision, digest, purpose, bytes.length, budget, requireLive);
    }

    private static String key(String tenant, String query, Purpose purpose, String digest) {
        return "task-window/" + Sha256Digests.sha256Hex(tenant) + "/" + Sha256Digests.sha256Hex(query)
                + "/" + purpose.tag + "/" + digest + ".pb";
    }

    private static byte[] start(ExactObjectRevision.Target target, String digest) {
        return (target.provider() + "\n" + target.scopeSha256() + "\n" + target.objectKey() + "\n"
                + target.sizeBytes() + "\n" + digest).getBytes(StandardCharsets.UTF_8);
    }

    /** A fresh Worker proof determines the expected report. Only the original ACK selects its version. */
    ReservedObjectTransfer.Verified confirmedReport(TaskWindowCustody saved, String tenant, String query,
            byte[] compact, MetaCallDeadline budget, Runnable requireLive) throws IOException {
        if (!saved.recovered() || location == null || provider == null
                || provider.storageType() != location.profile().type()
                || compact.length == 0 || compact.length > Purpose.REPORT.limit) {
            throw new IOException("Invalid original report custody");
        }
        String digest = Sha256Digests.sha256Hex(compact);
        var target = location.exactTarget(key(tenant, query, Purpose.REPORT, digest), compact.length);
        var reserved = saved.originalBytes("report-start", 64 * 1024).orElseThrow();
        var ack = saved.originalBytes("report-ack", 1024).orElseThrow();
        var version = new String(ack, StandardCharsets.UTF_8);
        if (!Arrays.equals(reserved, start(target, digest))
                || !Arrays.equals(ack, version.getBytes(StandardCharsets.UTF_8))) {
            throw new IOException("Original report does not match the Worker or storage route");
        }
        requireLive.run();
        var accessor = provider.accessor(location.profile());
        if (!accessor.supportsExactVersionReads()) throw new IOException("Exact report version unavailable");
        return verify(accessor, target.acknowledged(version), digest, Purpose.REPORT, compact.length, budget, requireLive);
    }

    private ReservedObjectTransfer.Verified verify(ObjectStoreAccessor accessor, ExactObjectRevision revision,
            String digest, Purpose purpose, int expectedBytes, MetaCallDeadline budget, Runnable requireLive)
            throws IOException {
        var timer = ManagedExecutorFactory.newSingleThreadScheduledExecutor("task-window-read");
        try {
            ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, revision, digest, purpose.limit, size -> {
                if (size != expectedBytes) throw new IllegalStateException("Task window original size changed");
            }, () -> Duration.ofNanos(budget.remainingNanos()), timer, requireLive);
        } finally {
            timer.shutdownNow();
        }
        return new ReservedObjectTransfer.Verified(revision, digest);
    }
}
