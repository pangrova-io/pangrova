package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShufflePublication;
import org.pangrova.shuffle.api.ShuffleRegistration;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence.Allocation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.TreeMap;

/** Exact remote registration and publication facts, deliberately separate from any Worker read or store grant. */
record LiveQueryShuffleWitness(String graphSha256, ShufflePublication publication, Allocation allocation,
        ShuffleExecutionOwner issuingOwner, int partitionCount, int producerCount, String producerSetSha256) {

    LiveQueryShuffleWitness {
        Objects.requireNonNull(publication);
        Objects.requireNonNull(allocation);
        Objects.requireNonNull(issuingOwner);
        if (!Sha256Digests.isSha256Hex(graphSha256) || !Sha256Digests.isSha256Hex(producerSetSha256)
                || !allocation.shuffleId().equals(publication.allocationId()) || partitionCount <= 0
                || producerCount <= 0) {
            throw new IllegalArgumentException("Invalid original query shuffle allocation evidence");
        }
    }

    static LiveQueryShuffleWitness registered(String graphSha256, ShuffleRegistration original, Allocation allocation,
            ShuffleExecutionOwner owner) {
        var expected = HexFormat.of().formatHex(ShuffleProducerSetChecksum.forContiguousPartitions(
                original.queryId(), original.stageId(), original.planEpoch(), original.expectedProducerCount()));
        if (!expected.equals(HexFormat.of().formatHex(original.expectedProducerSetChecksum()))) {
            throw new IllegalArgumentException("Query shuffle registration differs from its physical producer roster");
        }
        var publication = new ShufflePublication(original.queryId(), original.stageId(), original.planEpoch(),
                allocation.shuffleId());
        return new LiveQueryShuffleWitness(graphSha256, publication, allocation, owner, original.numPartitions(),
                original.expectedProducerCount(), expected);
    }

    CommittedOriginal finalized(ShuffleExecutionOwner reportingOwner, ShuffleCommitReceipt verified,
            byte[] providerResponse) {
        if (!issuingOwner.equals(reportingOwner) || providerResponse.length == 0) {
            throw new IllegalArgumentException("Original query publication must come from its exact issuing owner");
        }
        return new CommittedOriginal(this, fingerprint(verified), Sha256Digests.sha256Hex(providerResponse));
    }

    private String fingerprint(ShuffleCommitReceipt receipt) {
        if (!publication.equals(receipt.publication()) || producerCount != receipt.producerCount()
                || !producerSetSha256.equals(receipt.producerSetSha256())
                || partitionCount != receipt.partitions().size()) {
            throw new IllegalArgumentException("Query shuffle publication changed its original allocation or roster");
        }
        // Provider receipt is structured; include all partition/range facts in deterministic logical order.
        try {
            return Sha256Digests.sha256Hex(CanonicalJsonMapper.writeValueAsBytes(new TreeMap<>(receipt.partitions())));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot fingerprint the original shuffle content", failure);
        }
    }

    record CommittedOriginal(LiveQueryShuffleWitness registration, String contentSha256, String wireSha256) {
        CommittedOriginal {
            Objects.requireNonNull(registration);
            if (!Sha256Digests.isSha256Hex(contentSha256) || !Sha256Digests.isSha256Hex(wireSha256)) {
                throw new IllegalArgumentException("Invalid committed query shuffle fingerprint");
            }
        }

        /** Must be supplied by the same trusted provider under the successor's newly issued read grant. */
        void requireRecoveredReceipt(ShuffleCommitReceipt recovered) {
            if (!contentSha256.equals(registration.fingerprint(recovered))) {
                throw new IllegalArgumentException("Recovered shuffle content differs from the original publication");
            }
        }
    }
}
