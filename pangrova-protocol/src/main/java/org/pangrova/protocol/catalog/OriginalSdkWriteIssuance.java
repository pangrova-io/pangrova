package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.HexFormat;
import java.util.List;

/** Exact original file inventory allocated before SDK Worker dispatch, independent of final commit fingerprint. */
@Internal
public interface OriginalSdkWriteIssuance {
    /** Each format-owned allocation is permanently attributable to one original execution kind. */
    default org.pangrova.protocol.v2.TaskKind originalTaskKind() {
        return org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE;
    }

    /** Ordinary SDK allocations do not carry a CDC source contract. */
    default void requireCdcSource(org.pangrova.protocol.v2.CdcIngestBinding source) {
        throw new IllegalArgumentException("SDK allocation has no original CDC source contract");
    }

    /** Some fixed original SDK mutation cohorts own exactly one issued writer. */
    default boolean requiresExclusiveWriter() { return false; }

    /** Immutable stage and partition selected by a single format-owned writer. */
    record Partition(int stageId, int partitionId) {
        static Partition from(org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
            var attempt = seal.getAttempt();
            return new Partition(attempt.getStageId(), attempt.getPartitionId());
        }
    }

    String format();
    SourceCatalogDeployment deployment();
    String tenant();
    String qualifiedTable();
    long baseSnapshot();
    StorageType provider();
    CatalogObjectMembership.Scope scope();
    String outputHandleSha256();
    String uri();
    /** Ordered, immutable original output inventory. Singleton providers keep their existing allocation. */
    default List<String> uris() { return List.of(uri()); }
    String executionId();
    String taskId();
    String generation();
    String allocationSha256();
    boolean matchesOriginalOwner(String ownerId, String ownerIncarnation, long fencingToken);
    boolean matchesCanonicalSeal(byte[] original);

    /** Verifies the persisted original connector handle, without exposing its transport message. */
    static String originalOutputHandleSha256(byte[] encoded) {
        try {
            var binding = WriteOutputBinding.parseFrom(encoded);
            if (!binding.hasConnector() || !binding.getConnector().hasOutputHandle()) {
                throw new IllegalArgumentException("Original SDK worker handle unavailable");
            }
            var output = binding.getConnector().getOutputHandle();
            if (!ProtocolChecksums.sha256(output.getPayload()).equals(output.getPayloadChecksum())) {
                throw new IllegalArgumentException("Original SDK worker handle digest differs");
            }
            return HexFormat.of().formatHex(output.getPayloadChecksum().getDigest().toByteArray());
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original SDK worker handle", invalid);
        }
    }

}
