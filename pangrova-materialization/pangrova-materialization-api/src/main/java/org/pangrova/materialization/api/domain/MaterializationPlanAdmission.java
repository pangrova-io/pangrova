package org.pangrova.materialization.api.domain;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.execution.api.stage.MaterializationReadScope;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Original internal pre-dispatch evidence, not a write permission or another attempt lifecycle. */
public record MaterializationPlanAdmission(AttemptId attempt, Owner owner, String sourceVectorHash,
        String strategyPlanSha256, Optional<String> affectedMembershipSha256,
        Optional<ConnectorIntervalEvidence> connectorInterval, MaterializationReadScope read,
        Optional<BaseEvidence> base, OutputEvidence output) {

    private static final int MAX_PHYSICAL_IDENTITY_BYTES = 8192;

    public MaterializationPlanAdmission {
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(owner, "owner");
        requireDigest(sourceVectorHash);
        requireDigest(strategyPlanSha256);
        affectedMembershipSha256 = Objects.requireNonNull(affectedMembershipSha256, "affectedMembershipSha256");
        affectedMembershipSha256.ifPresent(MaterializationPlanAdmission::requireDigest);
        connectorInterval = Objects.requireNonNull(connectorInterval, "connectorInterval");
        Objects.requireNonNull(read, "read");
        base = Objects.requireNonNull(base, "base");
        Objects.requireNonNull(output, "output");
        if ((affectedMembershipSha256.isPresent() && connectorInterval.isPresent())
                || (affectedMembershipSha256.isPresent() || connectorInterval.isPresent()) != base.isPresent()) {
            throw new IllegalArgumentException("Incremental evidence and published base must agree");
        }
        if (connectorInterval.isPresent()
                && read.sources().size() != (connectorInterval.orElseThrow().targetRead() ? 2 : 1)) {
            throw new IllegalArgumentException("Read scope does not match the verified connector interval");
        }
        boolean append = connectorInterval.map(interval -> interval.mode() == ChangeSetMode.APPEND_ONLY).orElse(false);
        if (append != read.sources().stream().anyMatch(MaterializationReadScope.AppendMember.class::isInstance)) {
            throw new IllegalArgumentException("Append interval requires the exact admitted range member");
        }
    }

    /** Exact verified connector interval for partition and append strategies; affected-key keeps its own membership. */
    public record ConnectorIntervalEvidence(ChangeSetMode mode, String changeSetSha256, String proofSha256,
            String strategyVersion, boolean targetRead) {
        public ConnectorIntervalEvidence {
            if (mode != ChangeSetMode.PARTITION_REPLACE && (mode != ChangeSetMode.APPEND_ONLY || !targetRead)) {
                throw new IllegalArgumentException("Unsupported retained connector interval mode");
            }
            requireDigest(changeSetSha256);
            requireDigest(proofSha256);
            requireText(strategyVersion, 128);
        }
    }

    /** Immutable portion of the existing execution anchor; never a new lease. */
    public record Owner(String executionId, String ownerId, String incarnation, long fencingToken) {
        public Owner {
            requireText(executionId, 128);
            requireText(ownerId, 128);
            requireText(incarnation, 64);
            if (fencingToken <= 0) throw new IllegalArgumentException("Invalid execution fence");
        }
    }

    /** Physically observed Iceberg identity from the selected/allocated connector handle. */
    public record PhysicalIdentity(String catalogSha256, UUID tableUuid, String location, String schemaSha256) {
        public PhysicalIdentity {
            requireDigest(catalogSha256);
            Objects.requireNonNull(tableUuid, "tableUuid");
            requireText(location, MAX_PHYSICAL_IDENTITY_BYTES);
            requireDigest(schemaSha256);
        }
    }

    public record BaseEvidence(long publishedSnapshot, PhysicalIdentity identity) {
        public BaseEvidence {
            if (publishedSnapshot <= 0) throw new IllegalArgumentException("Invalid published base snapshot");
            Objects.requireNonNull(identity, "identity");
        }
    }

    /** Same actual allocation and authorization bytes that will enter the existing redo journal. */
    public record OutputEvidence(PhysicalIdentity identity, String handleSha256, String authorizationSha256) {
        public OutputEvidence {
            Objects.requireNonNull(identity, "identity");
            requireDigest(handleSha256);
            requireDigest(authorizationSha256);
        }
    }

    private static void requireDigest(String digest) {
        if (!Sha256Digests.isSha256Hex(digest)) throw new IllegalArgumentException("Invalid canonical digest");
    }

    private static void requireText(String text, int limit) {
        if (text == null || text.isBlank() || text.indexOf(0) >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)
                || text.getBytes(StandardCharsets.UTF_8).length > limit) {
            throw new IllegalArgumentException("Invalid bounded admission identity");
        }
    }
}
