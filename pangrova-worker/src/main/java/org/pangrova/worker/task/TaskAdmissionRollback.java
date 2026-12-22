package org.pangrova.worker.task;

/** Completes independent rollback actions before propagating the original cleanup failure. */
final class TaskAdmissionRollback {
    private TaskAdmissionRollback() {}

    static void release(Runnable... actions) {
        attemptAll(java.util.Arrays.asList(actions), Runnable::run);
    }

    static void retryRetained(WorkerTaskRegistry tasks) {
        attemptAll(tasks.values(), info -> {
            if (tasks.get(info.taskId()) == info) info.retryCleanup();
        });
    }

    private static <T> void attemptAll(Iterable<T> owners, java.util.function.Consumer<T> action) {
        Throwable failure = null;
        for (T owner : owners) {
            try {
                action.accept(owner);
            } catch (RuntimeException | Error error) {
                if (failure == null) {
                    failure = error;
                } else if (failure != error) {
                    failure.addSuppressed(error);
                }
            }
        }
        if (failure instanceof RuntimeException error) {
            throw error;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }
}
