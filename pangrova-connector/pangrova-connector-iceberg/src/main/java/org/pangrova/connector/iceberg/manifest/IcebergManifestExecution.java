package org.pangrova.connector.iceberg.manifest;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** Keep SDK manifest tasks inside the calling operation's finite stream and draft reservations. */
@Internal
public final class IcebergManifestExecution {
    private IcebergManifestExecution() {}

    /** Requests synchronous manifest work within the caller's reserved I/O budget. */
    public interface InlinePlanning extends FileIO {}

    /** A scan is lazy. Own the executor until the last page or early close, including delete planning. */
    public static CloseableIterable<FileScanTask> planFiles(TableScan scan) {
        if (!(scan.table().io() instanceof InlinePlanning)) return scan.planFiles();
        var manifests = new InlineExecutor();
        try {
            return CloseableIterable.whenComplete(scan.planWith(manifests).planFiles(), manifests::shutdown);
        } catch (RuntimeException | Error failure) {
            manifests.shutdown();
            throw failure;
        }
    }

    /** Share the caller's file reservation across manifest filtering and replacement writes. */
    public static void commit(SnapshotUpdate<?> update) {
        // Filtering can create replacement manifests too. Both pools share one full-file reservation.
        var manifests = new InlineExecutor();
        try {
            update.scanManifestsWith(manifests);
            update.writeManifestsWith(manifests, 1);
            update.commit();
        } finally {
            manifests.shutdown();
        }
    }

    /** Synchronous and per operation. No queue, threads or process-wide SDK settings. */
    private static final class InlineExecutor extends AbstractExecutorService {
        private final CountDownLatch closed = new CountDownLatch(1);

        @Override public synchronized void execute(Runnable command) {
            if (isShutdown()) throw new RejectedExecutionException("Iceberg manifest operation already closed");
            command.run();
        }

        @Override public synchronized void shutdown() { closed.countDown(); }

        @Override public List<Runnable> shutdownNow() {
            shutdown();
            return List.of();
        }

        @Override public boolean isShutdown() { return closed.getCount() == 0; }
        @Override public boolean isTerminated() { return isShutdown(); }
        @Override public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return closed.await(timeout, unit);
        }
    }
}
