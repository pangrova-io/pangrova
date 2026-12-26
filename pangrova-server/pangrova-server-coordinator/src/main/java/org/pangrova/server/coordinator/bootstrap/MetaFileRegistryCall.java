package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Shared bounded invocation boundary for the authoritative Meta FILE/Stage
 * namespace and storage-profile registry. Failures never fall back to the
 * retired local metadata authority.
 */
final class MetaFileRegistryCall {
    private static final Duration CALL_BUDGET = Duration.ofSeconds(10);

    private MetaFileRegistryCall() {}

    @FunctionalInterface
    interface Work<T> {
        T run(FileRegistryAuthorityClient client,
                org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CoordinatorActor actor,
                Instant deadline, MetaCallDeadline workflow);
    }

    static <T> T invoke(CoordinatorMetaRuntime runtime, String operation, Work<T> work) {
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(work, "work");
        Instant deadline = MetaCallDeadline.absoluteAfter(CALL_BUDGET);
        try {
            MetaCallDeadline workflow = MetaCallDeadline.start(deadline, CALL_BUDGET);
            runtime.requireLive();
            var actor = actor(runtime, deadline);
            var client = runtime.fileRegistryAuthority();
            // Current enrollment has its own RPC. Recheck local catalog and hard
            // admission after it returns, before sending a new registry operation.
            runtime.requireLive();
            var result = work.run(client, actor, deadline, workflow);
            // Never discard a known mutation receipt or replace an explicit refusal.
            // Both presence and absence require live read authority at delivery.
            if (result instanceof FileRegistryAuthorityClient.Found<?>
                    || result instanceof FileRegistryAuthorityClient.Missing<?>) {
                workflow.requireLive();
                runtime.requireLive();
            }
            return result;
        } catch (StatusRuntimeException failure) {
            throw new FileStorageException("Meta " + operation + " is unavailable", failure);
        } catch (IllegalStateException failure) {
            throw new FileStorageException("Meta " + operation + " is unavailable: "
                    + failure.getMessage(), failure);
        }
    }

    static FileStorageException refused(String operation, SourceAuthorityUnavailable.Reason reason) {
        return new FileStorageException("Meta " + operation + " was refused: " + reason.name());
    }

    private static org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CoordinatorActor actor(
            CoordinatorMetaRuntime runtime, Instant deadline) {
        var fence = runtime.currentProcessFence();
        var identity = fence.getIdentity();
        var enrollment = runtime.readCoordinatorEnrollment(deadline);
        if (!enrollment.hasIdentity() || !enrollment.getIdentity().equals(identity)
                || !enrollment.hasEnrollmentRevision() || enrollment.getEnrollmentRevision() <= 0
                || enrollment.getCertificateSha256().size() != 32) {
            throw new IllegalStateException(
                    "Current Coordinator Meta enrollment is unavailable for FILE/Stage authority");
        }
        return new org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CoordinatorActor(
                enrollment.getCertificateSha256().toByteArray(), enrollment.getEnrollmentRevision(),
                identity.getCoordinatorId(), identity.getIncarnation());
    }
}
