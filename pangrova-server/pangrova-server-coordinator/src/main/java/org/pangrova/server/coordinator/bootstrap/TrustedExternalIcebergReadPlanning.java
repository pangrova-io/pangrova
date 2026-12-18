package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/** Coordinator-only projection of independent, exact V161 planning acceptance. */
final class TrustedExternalIcebergReadPlanning {
    private static final String PREFIX = "ICEBERG112:V161_OSS_PLAN_V1:";
    private final VerifiedRole role;

    TrustedExternalIcebergReadPlanning(VerifiedRole role) {
        this.role = Objects.requireNonNull(role);
        if (role.acceptance().role() != TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING) {
            throw new IllegalArgumentException("Expected independent external Iceberg planning evidence");
        }
    }

    void require(ExternalIcebergReadSnapshot original, String plannerArtifactSha256, long bytes) {
        if (!role.acceptance().cohorts().contains(cohort(original, plannerArtifactSha256, bytes))) {
            throw new SecurityException("External Iceberg planning differs from its signed V161 scope");
        }
    }

    static String cohort(ExternalIcebergReadSnapshot original, String artifact, long bytes) {
        if (!Sha256Digests.isSha256Hex(artifact) || bytes <= 0 || !original.tableRoot().startsWith("oss://")) {
            throw new IllegalArgumentException("Expected an isolated OSS planning artifact and explicit budget");
        }
        var deployment = original.deployment();
        var key = original.key();
        var input = new StringBuilder(PREFIX);
        for (var value : List.of(artifact, deployment.catalog(), deployment.incarnation(),
                Long.toString(deployment.revision()), key.tenant(), key.table().schema(), key.table().table(),
                original.registrationId(), original.registrationSha256(), original.storageScopeSha256(),
                original.tableRoot(), original.metadataUri(), original.tableUuid().toString(),
                Long.toString(original.snapshot()), Long.toString(original.sequence()), Long.toString(bytes))) {
            input.append(value.length()).append(':').append(value);
        }
        return PREFIX + Sha256Digests.sha256Hex(input.toString().getBytes(StandardCharsets.UTF_8));
    }
}
