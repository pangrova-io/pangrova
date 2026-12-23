package org.pangrova.ai.worker.invocation;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.capability.AiRequestConstraints;
import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.exception.AiInvocationException;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiInlineMediaAdmissionTest {
    private static final int REQUEST_BYTES = 1024;
    private static final int BLOCKED_MILLIS = 250;
    private static final int REQUEST_LIMIT_BYTES = 64 * 1024;
    private static final int TASK_TIMEOUT_SECONDS = 20;

    @Test
    void originalModelPermitCoversPreparationAndSequentialSendsAcrossTenants() throws Exception {
        var manager = new AiInvocationBudgetManager();
        var executor = Executors.newSingleThreadExecutor();
        try (var first = admission(manager, "tenant-a"); var second = admission(manager, "tenant-b")) {
            first.prepareInlineMedia();
            assertThat(first.usage().getProviderAttempts()).isZero();
            var waiting = new CountDownLatch(1);
            var follower = executor.submit(() -> {
                waiting.countDown();
                second.prepareInlineMedia();
                try (var ignored = second.openAttempt(REQUEST_BYTES)) {
                    return second.usage().getProviderAttempts();
                }
            });
            assertThat(waiting.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> follower.get(BLOCKED_MILLIS, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
            assertThatThrownBy(() -> first.openAttempt(Long.MAX_VALUE))
                    .isInstanceOf(AiInvocationException.class);
            assertThat(first.usage().getProviderAttempts()).isZero();

            try (var ignored = first.openAttempt(REQUEST_BYTES)) {
                assertThatThrownBy(() -> first.openAttempt(REQUEST_BYTES))
                        .isInstanceOf(AiInvocationException.class);
            }
            try (var ignored = first.openAttempt(REQUEST_BYTES)) {
                assertThat(first.usage().getProviderAttempts()).isEqualTo(2);
            }
            assertThat(follower).isNotDone();
            first.close();
            assertThat(follower.get(5, TimeUnit.SECONDS)).isEqualTo(1);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void cancellationAndPreSendFailureReleaseOnlyTheirActualPermits() throws Exception {
        var manager = new AiInvocationBudgetManager();
        var executor = Executors.newSingleThreadExecutor();
        try (var failedEncoder = admission(manager, "tenant-a");
                var cancelled = admission(manager, "tenant-b");
                var successor = admission(manager, "tenant-c")) {
            failedEncoder.prepareInlineMedia();
            var waiting = new CountDownLatch(1);
            var result = executor.submit(() -> {
                waiting.countDown();
                cancelled.prepareInlineMedia();
            });
            assertThat(waiting.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> result.get(BLOCKED_MILLIS, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
            cancelled.cancel();
            assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(AiInvocationException.class);
            assertThat(failedEncoder.usage().getProviderAttempts()).isZero();
            failedEncoder.close();

            successor.prepareInlineMedia();
            try (var ignored = successor.openAttempt(REQUEST_BYTES)) {
                assertThat(successor.usage().getProviderAttempts()).isEqualTo(1);
            }
            assertThatThrownBy(cancelled::prepareInlineMedia)
                    .isInstanceOfSatisfying(AiInvocationException.class, failure ->
                        assertThat(failure.category()).isEqualTo(AiFailureCategory.AUTHORIZATION));
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static AiTransportTestAdmission admission(AiInvocationBudgetManager manager, String tenant) {
        var limits = new AiTransportTestAdmission.Limits(1, 1024, 1024, 1024 * 1024, 1024 * 1024, 1024 * 1024,
                new AiRequestConstraints(1024, 1024, REQUEST_LIMIT_BYTES, REQUEST_LIMIT_BYTES));
        return new AiTransportTestAdmission(manager, tenant, AiOperation.TEXT_GENERATION, 0,
                1, 1, limits, Instant.now().plusSeconds(TASK_TIMEOUT_SECONDS));
    }
}
