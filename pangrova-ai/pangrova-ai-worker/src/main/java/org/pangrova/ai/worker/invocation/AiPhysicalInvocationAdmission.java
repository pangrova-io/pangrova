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
    private boolean preparingInlineMedia;
    private AiInvocationPermits inlineMediaPermits;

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

    /**
     * Acquire the original physical permit before full media preparation.
     * No request bytes or attempt count are recorded until the encoded send.
     */
    void reserveInlineMediaPreparation() {
        synchronized (this) {
            requireOpen();
            if (preparingInlineMedia || attempts != 0) {
                throw new IllegalStateException("AI inline media admission must precede the first send");
            }
            preparingInlineMedia = true;
        }
        var permits = acquirePermits();
        boolean retained = false;
        try {
            synchronized (this) {
                requireOpen();
                inlineMediaPermits = permits;
                retained = true;
            }
        } finally {
            if (!retained) permits.close();
        }
    }

    PhysicalAttempt openAttempt(long requestBytes) {
        constraints.requireRequestBytes(requestBytes);
        synchronized (this) {
            requireOpen();
            if (preparingInlineMedia) {
                if (inlineMediaPermits == null || liveAttempts != 0) {
                    throw budgetExceeded("AI inline media invocation already has an active or pending send");
                }
                // The invocation retains the permit across encoding and sequential sends.
                return beginAttempt(requestBytes, null);
            }
        }
        var permits = acquirePermits();
        boolean retained = false;
        try {
            synchronized (this) {
                requireOpen();
                var attempt = beginAttempt(requestBytes, permits);
                retained = true;
                return attempt;
            }
        } finally {
            if (!retained) permits.close();
        }
    }

    private AiInvocationPermits acquirePermits() {
        return AiInvocationPermits.acquire(
                task, deadline, task.concurrency, budgets.operator().concurrency, model.concurrency());
    }

    private PhysicalAttempt beginAttempt(long requestBytes, AiInvocationPermits ownedPermits) {
        if (attempts >= reservation.maxAttempts()) {
            throw budgetExceeded("AI provider exceeded its exact invocation retry envelope");
        }
        task.chargeAttempt(budgets, requestBytes, reservation, attempts == 0);
        attempts++;
        liveAttempts++;
        return new Attempt(ownedPermits);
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
                    if (inlineMediaPermits != null) inlineMediaPermits.close();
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
                if (permits != null) permits.close();
                synchronized (AiPhysicalInvocationAdmission.this) {
                    liveAttempts--;
                    finalizeIfIdle();
                }
                if (costs != null) costs.recordTransport(elapsed);
            }
        }
    }
}
