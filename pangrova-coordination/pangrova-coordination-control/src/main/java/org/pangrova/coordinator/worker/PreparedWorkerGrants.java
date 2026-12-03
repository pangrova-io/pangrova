package org.pangrova.coordinator.worker;

import java.util.Base64;
import java.util.List;
import java.util.Objects;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

/** One immutable observation of local PREPARED grant bytes and the original attempt identities. */
@Internal
public record PreparedWorkerGrants(long bytes, List<Attempt> attempts) {
    public static final PreparedWorkerGrants EMPTY = new PreparedWorkerGrants(0, List.of());

    public PreparedWorkerGrants {
        if (bytes < 0) throw new IllegalStateException("Negative prepared grant accounting");
        attempts = List.copyOf(attempts);
    }

    /** An original local admission, not a new Worker grant or an authority to release it. */
    public static final class Attempt {
        private final String taskId;
        private final String executionId;
        private final WorkerExecutionIdentity worker;
        private final String canonicalIdentity;
        private final boolean exact;

        private Attempt(TaskAttemptId identity, WorkerExecutionIdentity worker) {
            this.taskId = identity.getTaskId();
            this.executionId = identity.getQueryOrJobId();
            this.worker = Objects.requireNonNull(worker);
            // All original canonical fields are retained, with immutable owned storage and
            // no generated-message object exposure or lossy projection.
            this.canonicalIdentity = encode(identity);
            this.exact = identity.hasWorkerExecutionIdentity()
                    && identity.getWorkerExecutionIdentity().equals(worker.toProto());
        }

        public static Attempt observe(TaskAttemptId identity, WorkerExecutionIdentity worker) {
            return new Attempt(Objects.requireNonNull(identity), worker);
        }

        public String taskId() { return taskId; }
        public String executionId() { return executionId; }
        public boolean exact() { return exact; }

        public boolean matches(TaskAttemptId identity) {
            return canonicalIdentity.equals(encode(identity));
        }

        private static String encode(TaskAttemptId identity) {
            return Base64.getEncoder().encodeToString(identity.toByteArray());
        }

        @Override public boolean equals(Object other) {
            return other instanceof Attempt attempt && worker.equals(attempt.worker)
                    && canonicalIdentity.equals(attempt.canonicalIdentity);
        }

        @Override public int hashCode() {
            return Objects.hash(worker, canonicalIdentity);
        }
    }
}
