package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.file.api.access.StageObjectRetention.Window;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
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

    /** Exercises the exact Stage authorization, immutable media selection and Worker read used by public delivery. */
    public static byte[] externalMediaWindow(TrainingDatasetStatementService statements, Key key,
            QuerySession reader, String manifest, String root, String member, long offset, int length) {
        var page = statements.externalMediaDescription(key, reader, manifest, 0, root).proof();
        assertThat(page.members()).anyMatch(value -> value.memberId().equals(member));
        var selection = new DatasetExternalMediaWindowBatch.SelectedRequest(member,
                new DatasetExternalMediaWindowBatch.Request("fixture-window", new Window(offset, length)));
        var parts = statements.readExternalMediaWindows(key, reader, manifest, root,
                List.of(selection), page.retainThrough(),
                () -> assertThat(reader.queryAuthority().orElseThrow().isClosed()).isFalse());
        assertThat(parts).singleElement().satisfies(part -> {
            assertThat(part.memberId()).isEqualTo(member);
            assertThat(part.part().offset()).isEqualTo(offset);
            assertThat(part.part().length()).isEqualTo(length);
        });
        return parts.get(0).part().data();
    }

    /** Exercises the owning module's retained media delivery with the real owner deadline and range cache. */
    public static byte[] retainedMediaWindow(DatasetExternalMediaProofs access, UserIdentity user, String tenant,
            DatasetExternalMediaManifest.DeclaredMember declared, DatasetExternalMediaManifest.Member admitted,
            Instant horizon, Instant ownerDeadline, Window window, Runnable requireCurrent,
            String manifest, String root) {
        var identity = new DatasetMediaRangeCache.Identity(tenant, user.principal(), manifest, root);
        var request = new DatasetExternalMediaWindowBatch.Request("frame", window);
        var parts = access.readBatch(user, tenant, declared, admitted, horizon, ownerDeadline,
                List.of(request), requireCurrent, identity);
        assertThat(parts).singleElement().satisfies(part -> {
            assertThat(part.offset()).isEqualTo(window.offset());
            assertThat(part.length()).isEqualTo(window.length());
        });
        return parts.get(0).data();
    }
}
