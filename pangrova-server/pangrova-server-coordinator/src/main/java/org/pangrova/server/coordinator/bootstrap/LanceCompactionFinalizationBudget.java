package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.LanceQualifiedFinalization;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;

/** Independently provisioned finite limits, stamped only with the original durable query ownership. */
record LanceCompactionFinalizationBudget(long producerReadBytes, long observerReadBytes, long memoryBytes,
        long maxWindowMs, long indexedProducerSpillBytes) {
    LanceCompactionFinalizationBudget(long producerReadBytes, long observerReadBytes, long memoryBytes,
            long maxWindowMs) {
        this(producerReadBytes, observerReadBytes, memoryBytes, maxWindowMs, 0);
    }

    LanceCompactionFinalizationBudget {
        if (!finite(producerReadBytes) || !finite(observerReadBytes) || !finite(memoryBytes)
                || !finite(maxWindowMs) || indexedProducerSpillBytes < 0
                || indexedProducerSpillBytes > LanceScalarIndexProposal.MAX_INDEX_BYTES) {
            throw new IllegalArgumentException("Lance finalization requires finite explicit resource budgets");
        }
    }

    LanceQualifiedFinalization.Grants bind(CompactionPlanningRequest request, ExecutionAnchor owner, long epoch) {
        long acquired = owner.acquiredAt().toEpochMilli();
        long deadline = Math.min(Math.addExact(acquired, maxWindowMs), request.deadlineEpochMs());
        if (!request.run().runId().toString().equals(owner.executionId()) || epoch <= 0
                || deadline <= acquired || deadline > owner.expiresAt().toEpochMilli()
                || memoryBytes > request.budget().maxWorkingSetBytesPerGroup()) {
            throw new IllegalArgumentException("Lance finalization exceeds its original owned planning budget");
        }
        return new LanceQualifiedFinalization.Grants(owner, epoch, deadline, producerReadBytes, observerReadBytes,
                memoryBytes, indexedProducerSpillBytes);
    }

    private static boolean finite(long value) {
        return value > 0 && value < Long.MAX_VALUE;
    }
}
