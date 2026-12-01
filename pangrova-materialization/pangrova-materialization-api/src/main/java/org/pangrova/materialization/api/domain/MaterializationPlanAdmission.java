package org.pangrova.materialization.api.domain;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Original internal pre-dispatch evidence, not a write permission or another attempt lifecycle. */
public record MaterializationPlanAdmission(AttemptId attempt, Owner owner, String sourceVectorHash,
        String strategyPlanSha256, Optional<String> affectedMembershipSha256,
        Optional<ConnectorIntervalEvidence> connectorInterval, ReadEvidence read,
        Optional<BaseEvidence> base, OutputEvidence output) {

    private static final int MAX_SOURCE_NAME_BYTES = 2048;
    private static final int MAX_PHYSICAL_IDENTITY_BYTES = 8192;
    private static final int MAX_READ_SCOPE_BYTES = 65536;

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
            throw new IllegalArgumentException("Partition read scope does not match the verified interval");
        }
    }

    /** Exact verified connector interval for the partition strategy; affected-key keeps its own membership. */
    public record ConnectorIntervalEvidence(ChangeSetMode mode, String changeSetSha256, String proofSha256,
            String strategyVersion, boolean targetRead) {
        public ConnectorIntervalEvidence {
            if (mode != ChangeSetMode.PARTITION_REPLACE) {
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

    /** Exact selected connector identity and deployment, not a current table name alone. */
    public record SelectedSource(String name, long snapshot, String sourceIdentity, String catalogSha256) {
        public SelectedSource {
            requireText(name, MAX_SOURCE_NAME_BYTES);
            requireText(sourceIdentity, MAX_PHYSICAL_IDENTITY_BYTES);
            requireDigest(catalogSha256);
            if (snapshot <= 0) throw new IllegalArgumentException("Invalid retained source snapshot");
        }
    }

    /** Canonical, length-framed version 1 scope; bounded before serialization. */
    public record ReadEvidence(String planSha256, List<SelectedSource> sources) {
        public ReadEvidence {
            requireDigest(planSha256);
            if (sources.isEmpty() || sources.size() > 16) {
                throw new IllegalArgumentException("Invalid selected source count");
            }
            sources = List.copyOf(sources.stream()
                    .sorted((a, b) -> Utf8Order.compareUnsigned(a.name(), b.name())).toList());
            if (sources.stream().map(SelectedSource::name).distinct().count() != sources.size()
                    || canonical(sources).length > MAX_READ_SCOPE_BYTES) {
                throw new IllegalArgumentException("Duplicate or oversized retained read scope");
            }
        }

        public byte[] canonicalScope() { return canonical(sources); }

        private static byte[] canonical(List<SelectedSource> sources) {
            try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
                frame(out, "materialization-read-scope-v1");
                out.writeInt(sources.size());
                for (var source : sources) {
                    frame(out, source.name());
                    out.writeLong(source.snapshot());
                    frame(out, source.sourceIdentity());
                    frame(out, source.catalogSha256());
                }
                return bytes.toByteArray();
            } catch (IOException impossible) {
                throw new IllegalStateException("Cannot encode in-memory read scope", impossible);
            }
        }

        private static void frame(DataOutputStream out, String text) throws IOException {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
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
