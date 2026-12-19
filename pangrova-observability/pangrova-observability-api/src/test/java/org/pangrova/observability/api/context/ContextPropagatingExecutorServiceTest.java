package org.pangrova.observability.api.context;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ContextPropagatingExecutorServiceTest {

    @Test
    void delegatesEachSubmissionToTheSelectedContextPolicy() throws Exception {
        AtomicInteger decorated = new AtomicInteger();
        TaskWrapper policy = new TaskWrapper() {
            @Override
            public Runnable wrap(Runnable task) {
                decorated.incrementAndGet();
                return task;
            }
            @Override
            public <T> Callable<T> wrap(Callable<T> task) {
                decorated.incrementAndGet();
                return task;
            }
        };
        var executor = Executors.newSingleThreadExecutor();
        var service = policy.wrapExecutorService(executor);
        try {
            assertThat(service.submit(() -> {}, "runnable").get(5, TimeUnit.SECONDS)).isEqualTo("runnable");
            var values = service.invokeAll(List.of(() -> 1, () -> 2), 5, TimeUnit.SECONDS);
            assertThat(values.get(0).get()).isEqualTo(1);
            assertThat(values.get(1).get()).isEqualTo(2);
            assertThat(service.<String>invokeAny(List.of(() -> "callable"), 5, TimeUnit.SECONDS))
                    .isEqualTo("callable");
            assertThat(decorated.get()).isEqualTo(4);
        } finally {
            service.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }
}
