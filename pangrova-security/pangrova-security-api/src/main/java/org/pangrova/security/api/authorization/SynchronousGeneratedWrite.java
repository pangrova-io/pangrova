package org.pangrova.security.api.authorization;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** One ordinary synchronous generated INSERT's original plan and later actual Native completion evidence. */
@Internal
public record SynchronousGeneratedWrite(Plan plan, Qualification qualification, Optional<Completion> completion) {
    private static final int MAX_TARGETS = 256;
    private static final int MAX_SOURCE_ORDINALS = 4_096;
    private static final int MAX_IDENTITY_LENGTH = 4_096;

    public SynchronousGeneratedWrite {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(qualification, "qualification");
        completion = Objects.requireNonNull(completion, "completion");
    }

    /** Joins the actual exact terminal receipt once, without replacing the original plan. */
    public SynchronousGeneratedWrite complete(Completion observed) {
        Objects.requireNonNull(observed, "observed");
        if (completion.isPresent() && !completion.orElseThrow().equals(observed)) {
            throw new IllegalArgumentException("Conflicting synchronous generated write completion");
        }
        return new SynchronousGeneratedWrite(plan, qualification, Optional.of(observed));
    }

    /** The explicitly qualified release and Native inventory observed by the original write owner. */
    @Internal
    public record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256, ConnectorFormat format) {
        public Qualification {
            digest(coordinatorArtifactSha256);
            digest(acceptanceEvidenceSha256);
            digest(nativeInventorySha256);
            Objects.requireNonNull(format, "format");
        }
    }

    /** Compiler-owned complete generated projection, before a Native task is dispatched. */
    @Internal
    public record Plan(String executionId, String planSha256, List<Target> targets) {
        public Plan {
            text(executionId);
            digest(planSha256);
            targets = List.copyOf(targets);
            if (targets.isEmpty() || targets.size() > MAX_TARGETS
                    || targets.stream().map(Target::ordinal).distinct().count() != targets.size()
                    || targets.stream().map(Target::column).distinct().count() != targets.size()
                    || targets.stream().map(Target::invocationId).distinct().count() != targets.size()) {
                throw new IllegalArgumentException("Synchronous generated write targets must be bounded and exact");
            }
        }
    }

    /** Exact managed output ordinal and ordered NEW source columns for one governed invocation. */
    @Internal
    public record Target(String column, int ordinal, int vectorDimension, String logicalModelName,
                         String invocationId, List<Integer> sourceOrdinals) {
        public Target {
            text(column);
            text(logicalModelName);
            text(invocationId);
            sourceOrdinals = List.copyOf(sourceOrdinals);
            if (ordinal < 0 || vectorDimension <= 0 || sourceOrdinals.isEmpty()
                    || sourceOrdinals.size() > MAX_SOURCE_ORDINALS
                    || sourceOrdinals.stream().anyMatch(value -> value < 0 || value == ordinal)
                    || sourceOrdinals.stream().distinct().count() != sourceOrdinals.size()) {
                throw new IllegalArgumentException("Invalid synchronous generated write target projection");
            }
        }
    }

    /** Exact winning task/request and joined Native output manifest; not a catalog publication. */
    @Internal
    public record Completion(String taskId, long planEpoch, int attemptId, long fencingToken,
                             String taskRequestSha256, String nativeReportSha256, String outputManifestSha256) {
        public Completion {
            text(taskId);
            digest(taskRequestSha256);
            digest(nativeReportSha256);
            digest(outputManifestSha256);
            if (planEpoch <= 0 || attemptId < 0 || fencingToken <= 0) {
                throw new IllegalArgumentException(
                        "Synchronous generated write completion requires exact task fencing");
            }
        }
    }

    private static void text(String value) {
        if (value == null || value.isBlank() || value.length() > MAX_IDENTITY_LENGTH) {
            throw new IllegalArgumentException("Synchronous generated write identity is absent or oversized");
        }
    }

    private static void digest(String value) {
        if (!Sha256Digests.isSha256Hex(value)) {
            throw new IllegalArgumentException("Synchronous generated write requires canonical SHA-256 evidence");
        }
    }
}
