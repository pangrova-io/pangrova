package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.lifecycle.QueryStateMachine.LiveReadCheckpointPermit.OriginalShuffleRecorder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/** Encodes exact original facts for the already admitted query's fenced journal writer. */
final class OriginalQueryShuffleJournal implements OriginalQueryShuffleEvidence.Journal {
    private final OriginalShuffleRecorder recorder;

    OriginalQueryShuffleJournal(OriginalShuffleRecorder recorder) {
        this.recorder = Objects.requireNonNull(recorder);
    }

    @Override
    public void recordRegistration(LiveQueryShuffleWitness registration) {
        record(registration, null);
    }

    @Override
    public void recordPublication(LiveQueryShuffleWitness.CommittedOriginal publication) {
        record(publication.registration(), new Commit(publication.contentSha256(), publication.wireSha256()));
    }

    private void record(LiveQueryShuffleWitness registration, Commit commit) {
        var publication = registration.publication();
        try {
            var saved = recorder.record(publication.stageId(), publication.generation(),
                    CanonicalJsonMapper.writeValueAsBytes(registration),
                    commit == null ? null : CanonicalJsonMapper.writeValueAsBytes(commit));
            if (!saved) {
                throw new IllegalStateException("Original query shuffle journal rejected the exact owner or attempt");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode original query shuffle evidence", failure);
        }
    }

    record Commit(String contentSha256, String wireSha256) { }
}
