package org.pangrova.ai.worker.invocation;

import org.pangrova.ai.api.invocation.PhysicalAttempt;
import org.pangrova.ai.worker.context.WorkerAiCallbackScope;
import org.pangrova.function.api.runtime.FunctionCallbackCosts;
import org.pangrova.ai.api.invocation.ClientExchange;
import org.pangrova.ai.api.invocation.ExchangeRegistration;

import org.pangrova.ai.api.capability.AiRequestConstraints;

import java.time.Instant;

import static org.pangrova.ai.worker.invocation.AiInvocationBudgetManager.budgetExceeded;

/** Logical invocation lifetime; each send has independent physical resource ownership. */
final class AiPhysicalInvocationAdmission implements AutoCloseable {
    private final FunctionCallbackCosts costs = WorkerAiCallbackScope.currentCosts();
    private final AiTaskBudget task;
    private final AiTaskBudget.BudgetReservation budgets;
    private final AiModelBudgetRegistry.Lease model;
    private final AiInvocationReservation reservation;
    private final AiRequestConstraints constraints;
    private final Instant deadline;
    private final Runnable onFinalized;
    private long attempts;
    private int liveAttempts;
    private boolean closed;
    private boolean finalized;
    private boolean reused;

    java.util.Optional<GeneratedEmbeddingCache.Scope> generatedScope() {
        return task.generatedScope;
    }

    /** The logical input grant is consumed even though no HTTP attempt or transport bytes are charged. */
    synchronized void consumeReusedBatch() {
        requireOpen();
        if (attempts != 0) throw new IllegalStateException("Embedding admission already consumed");
        task.chargeLogicalItems(reservation);
        reused = true;
    }

    AiPhysicalInvocationAdmission(
            AiTaskBudget task,
            AiTaskBudget.BudgetReservation budgets,
            AiModelBudgetRegistry.Lease model,
            AiInvocationReservation reservation,
            AiRequestConstraints constraints,
            Instant deadline,
            Runnable onFinalized) {
        this.task = task;
        this.budgets = budgets;
        this.model = model;
        this.reservation = reservation;
        this.constraints = constraints;
        this.deadline = deadline;
        this.onFinalized = onFinalized;
        if (costs != null) costs.markGoverned();
    }

    PhysicalAttempt openAttempt(long requestBytes) {
        constraints.requireRequestBytes(requestBytes);
        synchronized (this) {
            requireOpen();
        }
        AiInvocationPermits permits =
                AiInvocationPermits.acquire(
                        task,
                        deadline,
                        task.concurrency,
                        budgets.operator().concurrency,
                        model.concurrency());
        try {
            synchronized (this) {
                requireOpen();
                if (attempts >= reservation.maxAttempts()) {
                    throw budgetExceeded(
                            "AI provider exceeded its exact invocation retry envelope");
                }
                task.chargeAttempt(budgets, requestBytes, reservation, attempts == 0);
                attempts++;
                liveAttempts++;
                return new Attempt(permits);
            }
        } catch (RuntimeException failure) {
            permits.close();
            throw failure;
        }
    }

    synchronized long physicalAttempts() {
        return attempts;
    }

    synchronized void requireActiveResult() {
        requireOpen();
    }

    private void requireOpen() {
        if (closed || reused) {
            throw budgetExceeded("AI provider invocation is closed");
        }
        task.requireActive();
    }

    @Override
    public synchronized void close() {
        closed = true;
        finalizeIfIdle();
    }

    private void finalizeIfIdle() {
        if (closed && liveAttempts == 0 && !finalized) {
            finalized = true;
            try {
                task.finishLogical(budgets, reservation, attempts != 0 || reused);
            } finally {
                try {
                    model.close();
                } finally {
                    onFinalized.run();
                }
            }
        }
    }

    private final class Attempt implements PhysicalAttempt {
        private final AiInvocationPermits permits;
        private final long openedNanos = System.nanoTime();
        private long responseBytes;
        private boolean finished;

        Attempt(AiInvocationPermits permits) {
            this.permits = permits;
        }

        @Override
        public synchronized void acceptResponseBytes(long bytes) {
            if (finished) {
                throw new IllegalStateException("AI transport attempt is closed");
            }
            task.observeResponseBytes(bytes);
            if (bytes < 0 || bytes > constraints.maxResponseBytes() - responseBytes) {
                throw budgetExceeded("AI response body exceeds its exact request constraints");
            }
            task.retainResponseBytes(budgets, bytes);
            responseBytes += bytes;
        }

        @Override
        public synchronized ExchangeRegistration registerExchange(
                ClientExchange exchange) {
            if (finished) {
                throw new IllegalStateException("AI transport attempt is closed");
            }
            return task.registerExchange(exchange);
        }

        @Override
        public synchronized void close() {
            if (!finished) {
                finished = true;
                long elapsed = System.nanoTime() - openedNanos;
                permits.close();
                synchronized (AiPhysicalInvocationAdmission.this) {
                    liveAttempts--;
                    finalizeIfIdle();
                }
                if (costs != null) costs.recordTransport(elapsed);
            }
        }
    }
}
