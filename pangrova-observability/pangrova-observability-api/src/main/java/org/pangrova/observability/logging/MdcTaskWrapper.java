package org.pangrova.observability.logging;

import java.util.Map;
import java.util.concurrent.Callable;

import org.pangrova.observability.api.context.TaskWrapper;

/**
 * MDC-based implementation of {@link TaskWrapper} that captures and restores
 * SLF4J MDC context (trace_id, queryId, taskId) across async thread boundaries.
 *
 * <p>Captures MDC snapshot at decoration time (immutable copy), restores on the target
 * thread before execution, and cleans up after execution to prevent MDC leakage in
 * pooled threads.</p>
 *
 * <p>Thread safety: stateless singleton. All state is captured per-wrap invocation
 * into the returned task closure.</p>
 */
public final class MdcTaskWrapper implements TaskWrapper {

    @Override
    public Runnable wrap(Runnable task) {
        if (task == null) {
            throw new NullPointerException("task must not be null");
        }
        Map<String, String> snapshot = LogContext.snapshot();
        return () -> {
            Map<String, String> previous = LogContext.snapshot();
            LogContext.restore(snapshot);
            try {
                task.run();
            } finally {
                LogContext.restore(previous);
            }
        };
    }

    @Override
    public <T> Callable<T> wrap(Callable<T> task) {
        if (task == null) {
            throw new NullPointerException("task must not be null");
        }
        Map<String, String> snapshot = LogContext.snapshot();
        return () -> {
            Map<String, String> previous = LogContext.snapshot();
            LogContext.restore(snapshot);
            try {
                return task.call();
            } finally {
                LogContext.restore(previous);
            }
        };
    }
}
