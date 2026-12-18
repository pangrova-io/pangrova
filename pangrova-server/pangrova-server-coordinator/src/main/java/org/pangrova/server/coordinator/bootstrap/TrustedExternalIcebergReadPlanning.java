package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/** Coordinator-only projection of independent, exact V161 planning acceptance. */
final class TrustedExternalIcebergReadPlanning {
    private static final String PREFIX = "ICEBERG112:V161_OSS_PLAN_V2:";
    private static final String DELIMITER = ":";
    private static final int BUDGET_FIELDS_WITH_DIGEST = 4;

    /** Two disjoint reservations; the footer limit is nested inside physical planning, not additional bytes. */
    record Budget(long declarationBytes, long planningBytes, int footerBytes) {
        Budget {
            long maximum = ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES;
            if (declarationBytes <= 0 || planningBytes <= 0 || declarationBytes > maximum - planningBytes
                    || footerBytes <= 0 || footerBytes > planningBytes
                    || footerBytes > ExactObjectRangeTransfer.MAX_RANGE_BYTES) {
                throw new IllegalArgumentException("External Iceberg signed planning budget exceeds its bounds");
            }
        }
    }

    private final VerifiedRole role;

    TrustedExternalIcebergReadPlanning(VerifiedRole role) {
        this.role = Objects.requireNonNull(role);
        if (role.acceptance().role() != TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING) {
            throw new IllegalArgumentException("Expected independent external Iceberg planning evidence");
        }
        role.acceptance().cohorts().forEach(TrustedExternalIcebergReadPlanning::parseBudget);
    }

    Budget resolve(ExternalIcebergReadSnapshot original, String plannerArtifactSha256) {
        Budget selected = null;
        for (String statement : role.acceptance().cohorts()) {
            var budget = parseBudget(statement);
            if (!statement.equals(cohort(original, plannerArtifactSha256, budget))) continue;
            if (selected != null) {
                throw new SecurityException("External Iceberg planning has ambiguous signed V161 budgets");
            }
            selected = budget;
        }
        if (selected == null) {
            throw new SecurityException("External Iceberg planning differs from its signed V161 scope");
        }
        return selected;
    }

    void require(ExternalIcebergReadSnapshot original, String plannerArtifactSha256, long bytes) {
        if (resolve(original, plannerArtifactSha256).planningBytes() != bytes) {
            throw new SecurityException("External Iceberg planning differs from its signed V161 scope");
        }
    }

    static String cohort(ExternalIcebergReadSnapshot original, String artifact, Budget budget) {
        if (!Sha256Digests.isSha256Hex(artifact) || !original.tableRoot().startsWith("oss://")) {
            throw new IllegalArgumentException("Expected an isolated OSS planning artifact and explicit budget");
        }
        var deployment = original.deployment();
        var key = original.key();
        var input = new StringBuilder(PREFIX);
        for (var value : List.of(artifact, deployment.catalog(), deployment.incarnation(),
                Long.toString(deployment.revision()), key.tenant(), key.table().schema(), key.table().table(),
                original.registrationId(), original.registrationSha256(), original.storageScopeSha256(),
                original.tableRoot(), original.metadataUri(), original.tableUuid().toString(),
                Long.toString(original.snapshot()), Long.toString(original.sequence()),
                Long.toString(budget.declarationBytes()), Long.toString(budget.planningBytes()),
                Integer.toString(budget.footerBytes()))) {
            input.append(value.length()).append(':').append(value);
        }
        return PREFIX + budget.declarationBytes() + DELIMITER + budget.planningBytes() + DELIMITER
                + budget.footerBytes() + DELIMITER + Sha256Digests.sha256Hex(input.toString()
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static Budget parseBudget(String statement) {
        if (!statement.startsWith(PREFIX)) {
            throw new IllegalArgumentException("Expected canonical signed V161 OSS planning budget");
        }
        String[] fields = statement.substring(PREFIX.length()).split(DELIMITER, -1);
        if (fields.length != BUDGET_FIELDS_WITH_DIGEST) {
            throw new IllegalArgumentException("Expected canonical signed V161 OSS planning budget");
        }
        // TrustedReleaseEvidence.Acceptance already enforces canonical digits and SHA grammar.
        return new Budget(Long.parseLong(fields[0]), Long.parseLong(fields[1]), Integer.parseInt(fields[2]));
    }
}
