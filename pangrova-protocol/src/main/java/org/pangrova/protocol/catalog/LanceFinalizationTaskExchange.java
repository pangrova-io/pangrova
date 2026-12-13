package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/** Exact bounded metadata-only control response, never an object or publication credential. */
@Internal
public final class LanceFinalizationTaskExchange {
    public static final String PATH = "/v1/internal/lance-finalization-task";
    private static final int MAX_SEAL_BYTES = 2048;

    private LanceFinalizationTaskExchange() {}

    public record Opened(LanceCompactionFinalCommand locator, byte[] canonicalSeal) {
        public Opened {
            Objects.requireNonNull(locator);
            if (canonicalSeal == null || canonicalSeal.length == 0 || canonicalSeal.length > MAX_SEAL_BYTES) {
                throw new IllegalArgumentException("Invalid bounded original finalization task seal");
            }
            canonicalSeal = canonicalSeal.clone();
        }

        @Override public byte[] canonicalSeal() { return canonicalSeal.clone(); }

        /** Projects only the original canonical task, never the underlying journal row or catalog data. */
        public static Opened from(LanceCompactionFinalCommand locator, TaskAdmissionSealRequest issued) {
            CanonicalTaskAdmissionSeals.validate(issued, locator.taskId());
            return new Opened(locator, issued.toByteArray());
        }

        /** Confirms the independently authenticated service response matches the requested locator and assignment. */
        public TaskAdmissionSealRequest reopen(LanceCompactionFinalCommand expected,
                LanceCompactionFinalWorkerLease assignment) throws IOException {
            if (!locator.equals(expected)) throw new IOException("The returned finalization locator differs");
            var seal = TaskAdmissionSealRequest.parseFrom(canonicalSeal);
            if (!Arrays.equals(seal.toByteArray(), canonicalSeal)) {
                throw new IOException("The returned finalization seal is noncanonical");
            }
            expected.requireSeal(seal, assignment);
            return seal;
        }
    }
}
