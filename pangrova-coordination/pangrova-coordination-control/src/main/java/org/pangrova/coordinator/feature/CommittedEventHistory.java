package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.commit.WriteCommitReceipt;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.query.api.session.QuerySession;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Check a single ordered receipt interval before disclosing any member of it. */
final class CommittedEventHistory {
    private CommittedEventHistory() {}

    private record Partition(String topic, int partition) {}

    /** A bounded range can require several journal reads. Reopen current policy before exposing any result. */
    static <T> T authorizedMetadata(Runnable requireCurrent, java.util.function.Supplier<T> observe) {
        requireCurrent.run();
        var selected = observe.get();
        requireCurrent.run();
        return selected;
    }

    static Optional<TrainingDatasetReadService.CommittedProgress> progress(QuerySession caller,
            QualifiedTableName table, String stream, String epoch, WriteCommitJournal.CdcEventProgress progress,
            Function<String, Optional<WriteCommitReceipt>> lookup) {
        var batches = verify(caller, table, stream, epoch, progress.checkpoints(), lookup);
        if (batches.size() != 1 || batches.get(0).baseSnapshotId() != progress.sourceVersion()
                || !batches.get(0).executionId().equals(progress.checkpoints().get(0).queryId())) {
            return Optional.empty();
        }
        return Optional.of(new TrainingDatasetReadService.CommittedProgress(batches.get(0),
                progress.committedRows(), progress.committedStages(), progress.committedBytes(),
                progress.baseVersion(), progress.baseRowCount()));
    }

    static List<TrainingDatasetReadService.CommittedBatch> verify(QuerySession caller, QualifiedTableName table,
            String stream, String epoch, List<CdcWriteCheckpoint> checkpoints,
            Function<String, Optional<WriteCommitReceipt>> lookup) {
        if (checkpoints.isEmpty()) return List.of();
        if (checkpoints.size() > WriteCommitJournal.MAX_CDC_HISTORY_BATCHES) {
            throw new IllegalArgumentException("CDC history range exceeds its batch bound");
        }
        var origin = checkpoints.get(0).cdcSource().physicalSource();
        var ids = new HashSet<String>();
        var fingerprints = new HashSet<String>();
        var next = new HashMap<Partition, Long>();
        var result = new ArrayList<TrainingDatasetReadService.CommittedBatch>();
        for (var checkpoint : checkpoints) {
            var source = checkpoint.cdcSource();
            if (checkpoint.state() != WriteCommitState.COMMITTED || !source.streamId().equals(stream)
                    || !source.sourceEpoch().equals(epoch) || origin.isEmpty()
                    || !origin.equals(source.physicalSource())
                    || !ids.add(checkpoint.queryId()) || !fingerprints.add(checkpoint.commitFingerprint())) {
                return List.of();
            }
            var found = lookup.apply(checkpoint.queryId())
                    .filter(receipt -> receipt.queryId().equals(checkpoint.queryId())
                            && receipt.commitFingerprint().equals(checkpoint.commitFingerprint())
                            && source.equals(receipt.cdcSource())
                            && TrainingDatasetStatementService.matchesHistorySource(caller, table, receipt));
            if (found.isEmpty()) return List.of();
            // Partitions can alternate. Compare with the previous occurrence of this exact partition.
            for (var range : source.ranges()) {
                var key = new Partition(range.topic(), range.partition());
                var previous = next.put(key, range.endOffset());
                if (previous != null && previous.longValue() != range.startOffset()) return List.of();
            }
            // A verified control-only interval advances offsets but has neither a stage nor a read version.
            if (checkpoint.provenEmptyEvents()) continue;
            result.add(new TrainingDatasetReadService.CommittedBatch(checkpoint.queryId(),
                    found.orElseThrow().baseSnapshotId()));
        }
        return List.copyOf(result);
    }
}
