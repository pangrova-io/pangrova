package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/** Validates the process and its current enrollment for a selected execution grant. */
interface MetaQueryOwner {
    CoordinatorProcessFence currentProcessFence();

    CurrentCoordinatorEnrollment readEnrollment(Instant deadline);

    static MetaQueryOwner from(CoordinatorMetaRuntime runtime) {
        Objects.requireNonNull(runtime, "runtime");
        return new MetaQueryOwner() {
            @Override public CoordinatorProcessFence currentProcessFence() {
                return runtime.currentProcessFence();
            }

            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                return runtime.readCoordinatorEnrollment(deadline);
            }
        };
    }

    default SourceCatalogIntentCodec.DdlOwner requireOwner(ExecutionAnchor anchor, String queryId, Instant deadline) {
        if (!anchor.executionId().equals(queryId) || !anchor.expiresAt().isAfter(Instant.now())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var fence = currentProcessFence();
        var identity = fence.getIdentity();
        if (anchor.fencingToken() <= 0
                || !anchor.ownerId().equals(identity.getCoordinatorId())
                || !anchor.ownerIncarnation().equals(identity.getIncarnation())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var enrollment = readEnrollment(deadline);
        if (!enrollment.hasIdentity() || !enrollment.hasEnrollmentRevision()
                || enrollment.getEnrollmentRevision() <= 0
                || !enrollment.getIdentity().equals(identity)
                || enrollment.getCertificateSha256().size() != 32) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        String certificate = HexFormat.of().formatHex(enrollment.getCertificateSha256().toByteArray());
        return new SourceCatalogIntentCodec.DdlOwner(anchor, certificate, enrollment.getEnrollmentRevision());
    }
}
