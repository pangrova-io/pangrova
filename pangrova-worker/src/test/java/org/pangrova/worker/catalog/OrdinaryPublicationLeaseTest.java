package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication.Winner;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.net.URI;
import java.util.List;

/** Local evidence of the typed winner comparison, not a publication or a grant of storage. */
class OrdinaryPublicationLeaseTest {
    private static final String DATASET = "oss://bucket/warehouse/events.lance";

    @Test
    void matchesDistinctRetainedSidecarsToTheirOriginalFragmentsIndependentlyOfArrivalOrder() {
        var first = candidate(1);
        var second = candidate(2);
        OrdinaryPublicationLease.requireWinnerFragments(DATASET, List.of(first.winner(), second.winner()),
                List.of(second.fragment(), first.fragment()));
    }

    private record Candidate(Winner winner, DistributedWriteFragment fragment) {}

    private static Candidate candidate(int partition) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("write-1").setTaskId("task-" + partition)
                .setStageId(1).setPartitionId(partition).build();
        var sidecar = ByteString.copyFromUtf8("transaction-" + partition);
        var checksum = ProtocolChecksums.sha256(sidecar);
        String relative = "_pangrova/write-staging/task-" + partition + "/txn.pb";
        var txn = receipt(relative, sidecar);
        var winner = new Winner(attempt, receipt("data/p" + partition + ".lance",
                ByteString.copyFromUtf8("data-" + partition)), txn, partition, 32L * partition);
        var original = LanceWriteFragment.newBuilder().setDatasetUri(DATASET).setTaskAttempt(attempt)
                .setRowsWritten(winner.rows()).setInputBytes(winner.inputBytes())
                .setTransaction(LanceTransactionReference.newBuilder().setTaskAttempt(attempt)
                        .setRelativeObjectKey(relative).setSizeBytes(sidecar.size()).setSha256(checksum)
                        .setExactRevision(ObjectRevisionCodec.encode(txn.revision()))).build().toByteString();
        return new Candidate(winner, DistributedWriteFragment.newBuilder().setTaskAttempt(attempt)
                .setCommitMetadata(original).setSha256(ProtocolChecksums.sha256(original)).build());
    }

    private static ExactReceipt receipt(String relative, ByteString bytes) {
        String uri = DATASET + "/" + relative;
        String digest = Sha256Digests.sha256Hex(bytes.toByteArray());
        var revision = new ExactObjectRevision(StorageType.OSS, Sha256Digests.sha256Hex("original-scope"),
                URI.create(uri).getRawPath().substring(1), "object-version-" + digest, bytes.size());
        return new ExactReceipt(uri, revision, digest);
    }
}
