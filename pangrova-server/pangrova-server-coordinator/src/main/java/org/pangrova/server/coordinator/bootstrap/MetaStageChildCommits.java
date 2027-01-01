package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.coordinator.file.importing.StageImportChildWriter;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore.StageWriteIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.State;
import org.pangrova.protocol.meta.v1.StageImportChild;

import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Function;

/** Reads the native journal and accepted reservation under the original Stage fence. */
record MetaStageChildCommits(MetaStageImportIntents requests, Function<String, ExecutionAnchor> owner)
        implements StageImportChildWriter.ChildCommits {
    private static final int MISSING = 0;
    private static final int ACCEPTED = 2;
    private static final int ABORTED = 3;

    private MetaStageImportIntents.Request read(StageImportManifest manifest, String childId, ExecutionAnchor anchor) {
        var row = requests.owned(manifest.importId(), anchor);
        var child = row.stored().publication().child();
        if (row.job().manifest().filter(manifest::equals).isEmpty()
                || child == null || !child.hasWriteState() || !child.getExecutionId().equals(childId)
                || !StageImportRows.childExecutionId(manifest.importId()).equals(childId)) {
            throw new IllegalStateException("Missing or changed original Stage child");
        }
        return row;
    }

    @Override
    public boolean exists(StageImportManifest manifest, String childId, ExecutionAnchor anchor) {
        return read(manifest, childId, anchor).stored().publication().child().getWriteState() != MISSING;
    }

    @Override
    public Optional<SnapshotPublication> accepted(State state, StageWriteIntent binding, ExecutionAnchor anchor) {
        if (state.manifest().publicationMode() != org.pangrova.common.enums.StagePublicationMode.GOVERNED_CONTENT) {
            throw new IllegalStateException("An exact FILE snapshot also requires an independent physical row inspection");
        }
        var row = read(state.manifest(), binding.childExecutionId(), anchor);
        if (binding(row).filter(binding::equals).isEmpty()) {
            throw new IllegalStateException("Stage child publication does not match the frozen write");
        }
        return receipt(row);
    }

    @Override
    public boolean aborted(StageImportManifest manifest, String childId) {
        var row = read(manifest, childId, owner.apply(manifest.executionId()));
        return row.stored().publication().child().getWriteState() == ABORTED;
    }

    static Optional<StageWriteIntent> binding(MetaStageImportIntents.Request row) {
        var d = row.job().submission().destination();
        var t = d.target();
        return Optional.ofNullable(row.stored().publication().child()).map(child -> new StageWriteIntent(
                child.getExecutionId(), d.tableId(), t.catalog(), t.schema(), t.table(), t.fileColumn(),
                d.physicalTableId(), d.catalogIncarnation(), d.catalogRevision(), child.getBaseVersion(),
                hex(child.getRowsSha256()), hex(child.getSqlSha256()), row.job().discovered().size()));
    }

    static Optional<SnapshotPublication> receipt(MetaStageImportIntents.Request row) {
        StageImportChild child = row.stored().publication().child();
        if (child == null || !child.hasWriteState() || child.getWriteState() != ACCEPTED) return Optional.empty();
        return Optional.of(new SnapshotPublication(row.job().submission().destination().tableId(),
                Math.addExact(child.getBaseVersion(), 1), hex(child.getCommitFingerprint()),
                row.job().manifest().orElseThrow().sha256(), hex(child.getSnapshotManifestSha256())));
    }

    static String hex(ByteString value) {
        return HexFormat.of().formatHex(value.toByteArray());
    }
}
