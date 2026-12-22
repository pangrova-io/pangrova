package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.query.api.session.QuerySession;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-only assertion boundary for ordinary retained snapshot metadata preparation. */
public final class DatasetSnapshotReadAssertions {
    private DatasetSnapshotReadAssertions() {}

    /**
     * Exercises the owning module's exact internal read preparation and durable replay.
     * No connector authority, Worker task, or data endpoint leaves the assertion boundary.
     */
    public static void requirePreparedRead(TrainingDatasetStatementService statements,
            TrainingDatasetLifecycleStore lifecycle, ReadRequest request,
            QuerySession reader, Map<String, String> snapshots, Instant now) {
        var read = statements.snapshotRead(request.key(), reader, request.manifestSha256());
        var fence = read.session().snapshotReadFence().orElseThrow();
        assertThat(fence.sourceCount()).isEqualTo(snapshots.size());
        snapshots.forEach((source, snapshot) ->
                assertThat(read.session().sourceSnapshots()).containsEntry(source, Long.parseLong(snapshot)));
        for (var member : lifecycle.sourceHolds(request.key())) {
            var hold = member.hold();
            var selection = fence.requireSource(hold.source().id());
            assertThat(selection.sourceIdentity()).isEqualTo(hold.readIdentity());
            assertThat(selection.catalogSha256()).isEqualTo(hold.catalogSha256());
        }
        var lease = lifecycle.prepareRead(request, read.intent(), now);
        assertThat(lease.state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(lifecycle.prepareRead(request, read.intent(), now)).isEqualTo(lease);
    }
}
