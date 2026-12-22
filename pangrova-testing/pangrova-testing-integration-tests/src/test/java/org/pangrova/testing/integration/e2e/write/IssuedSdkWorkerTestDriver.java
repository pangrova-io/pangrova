package org.pangrova.testing.integration.e2e.write;

import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.pangrova.worker.connector.session.TaskConnectorSession;
import org.pangrova.worker.enums.DmlOperation;
import org.pangrova.worker.write.NativeWriteExecutor;
import org.pangrova.worker.write.WriteDescriptor;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the real JVM side of the Native JNI write adapter with an explicitly qualified private sink. */
public final class IssuedSdkWorkerTestDriver {
    private IssuedSdkWorkerTestDriver() {}

    /** The actual Arrow IPC batch and actual Worker session publish only the opaque sink-produced receipt. */
    public static byte[] produce(TaskRequest request, ConnectorOutputTableHandle handle,
            Supplier<ConnectorPageSink> open, long value) throws IOException {
        return produce(request, handle, open, new Long[] {value});
    }

    /** One original allocation may have a complete zero-row input or multiple typed rows. */
    public static byte[] produce(TaskRequest request, ConnectorOutputTableHandle handle,
            Supplier<ConnectorPageSink> open, Long[] values) throws IOException {
        String task = request.getAttempt().getTaskId();
        var session = TaskConnectorSession.from(request.getSecurity(), request.getAttempt(), "lake", Map.of());
        ConnectorPageSinkProvider sinkProvider = new ConnectorPageSinkProvider() {
            @Override
            public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction, ConnectorSession current,
                    ConnectorOutputTableHandle output) {
                return selected(current, output, "INSERT");
            }

            @Override
            public ConnectorPageSink createOverwritePageSink(ConnectorTransactionHandle transaction,
                    ConnectorSession current, ConnectorOutputTableHandle output) {
                return selected(current, output, "OVERWRITE");
            }

            private ConnectorPageSink selected(ConnectorSession current, ConnectorOutputTableHandle output, String mode) {
                if (!handle.equals(output) || !session.equals(current) || !mode.equals(handle.writeMode())) {
                    throw new IllegalStateException("Worker test private sink lost original task or write authority");
                }
                return open.get();
            }
        };
        var resources = new CatalogResourceResolver.CatalogResources(sinkProvider, session, handle, List.of("id"));
        var resolver = new CatalogResourceResolver() {
            private boolean bound;

            @Override public CatalogResources resolve(String taskId) {
                if (!bound || !task.equals(taskId)) throw new IllegalStateException("No original bound Worker task");
                return resources;
            }

            @Override public void bindTask(String taskId, TaskRequest original) {
                if (bound || !task.equals(taskId) || !request.equals(original)) {
                    throw new IllegalStateException("Worker task binding differs");
                }
                bound = true;
            }

            @Override public void releaseTask(String taskId) {
                if (!task.equals(taskId)) throw new IllegalStateException("Worker task release differs");
                bound = false;
            }
        };
        return values.length == 0 ? produceBatches(request, handle, resolver, () -> {})
                : produceBatches(request, handle, resolver, () -> {}, values);
    }

    /** Uses the actual private Worker catalog runtime and its genuine task lease. */
    public static byte[] produce(TaskRequest request, ConnectorOutputTableHandle handle, CatalogResourceResolver resolver,
            long value, Runnable afterBind) throws IOException {
        return produceBatches(request, handle, resolver, afterBind, new Long[] {value});
    }

    /** Actual typed ordinary Native write input; MERGE control is an extra canonical INTEGER vector. */
    public static byte[] produceKeyPayload(TaskRequest request, ConnectorOutputTableHandle handle,
            CatalogResourceResolver resolver, long[][]... pages) throws IOException {
        var mode = DmlOperation.valueOf(handle.writeMode());
        boolean mutation = mode == DmlOperation.MERGE;
        String task = request.getAttempt().getTaskId();
        var columns = new java.util.ArrayList<WriteDescriptor.ColumnSchema>();
        columns.add(new WriteDescriptor.ColumnSchema(mutation ? physical(0) : "id", "BIGINT"));
        columns.add(new WriteDescriptor.ColumnSchema(mutation ? physical(1) : "payload", "BIGINT"));
        if (mutation) columns.add(new WriteDescriptor.ColumnSchema(physical(2), "INTEGER"));
        try (var executor = new NativeWriteExecutor(resolver)) {
            executor.bindTask(task, request);
            try {
                long write = executor.beginWrite(new WriteDescriptor(mode, columns,
                        Map.of("taskId", task, WriteDescriptor.FILE_FORMAT_PROPERTY, "PARQUET")));
                long rows = 0;
                for (long[][] page : pages) {
                    byte[] arrow = NativeWriteBatchStreams.keyPayload(page, mutation);
                    executor.appendDirectBatch(write, NativeWriteBatchStreams.range(arrow, true), page.length,
                            columns.size());
                    rows = Math.addExact(rows, page.length);
                }
                var result = executor.commitWrite(write);
                assertThat(result.rowsWritten()).isEqualTo(rows);
                var retained = new java.util.concurrent.atomic.AtomicReference<byte[]>();
                executor.releaseTask(task, retained::set);
                assertThat(retained.get()).containsExactly(result.commitMetadata());
                assertThat(executor.drainCommitMetadataForTask(task)).isEmpty();
                return retained.get();
            } finally {
                executor.releaseTask(task);
            }
        }
    }

    private static String physical(int ordinal) {
        return org.pangrova.protocol.substrait.SubstraitRelationLayout.physicalAlias(ordinal);
    }

    /** All original pages share one Worker session and one original physical allocation. */
    public static byte[] produceBatches(TaskRequest request, ConnectorOutputTableHandle handle,
            CatalogResourceResolver resolver, Runnable afterBind, Long[]... pages) throws IOException {
        return produceBatches(request, DmlOperation.valueOf(handle.writeMode()), resolver, afterBind, pages);
    }

    /** The same original Arrow adapter, using the shared DML mode for an installed private format handle. */
    public static byte[] produceBatches(TaskRequest request, DmlOperation mode, CatalogResourceResolver resolver,
            Runnable afterBind, Long[]... pages) throws IOException {
        String task = request.getAttempt().getTaskId();
        try (var executor = new NativeWriteExecutor(resolver)) {
            executor.bindTask(task, request);
            try {
                afterBind.run();
                long write = executor.beginWrite(new WriteDescriptor(mode,
                        List.of(new WriteDescriptor.ColumnSchema("id", "BIGINT")),
                        Map.of("taskId", task, WriteDescriptor.FILE_FORMAT_PROPERTY, "PARQUET")));
                int rows = 0;
                for (Long[] page : pages) {
                    byte[] arrow = NativeWriteBatchStreams.integers("id", 1, page);
                    executor.appendDirectBatch(write, NativeWriteBatchStreams.range(arrow, true), page.length, 1);
                    rows = Math.addExact(rows, page.length);
                }
                var result = executor.commitWrite(write);
                assertThat(result.rowsWritten()).isEqualTo(rows);
                var retained = new java.util.concurrent.atomic.AtomicReference<byte[]>();
                executor.releaseTask(task, retained::set);
                byte[] receipt = retained.get();
                assertThat(receipt).containsExactly(result.commitMetadata());
                assertThat(executor.drainCommitMetadataForTask(task)).isEmpty();
                assertThat(executor.activeSessionCount()).isZero();
                return receipt;
            } finally {
                executor.releaseTask(task);
            }
        }
    }
}
