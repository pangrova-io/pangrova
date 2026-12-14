package org.pangrova.coordinator.file.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.identity.UserIdentity;

/** Original SQL input for the Native child. This proof does not authorize child admission or publication. */
@Internal
public final class FrozenStageNativeInput {
    private FrozenStageNativeInput() {}

    /** Constructed only by re-observing the original joined evidence and replaying the accepted row projection. */
    public static final class Prepared {
        private final StageImportStore.StageWriteIntent binding;
        private final StageImportRows.Plan rows;
        private final StageImportStore.FrozenReadObservation.Joined read;

        private Prepared(StageImportStore.StageWriteIntent binding, StageImportRows.Plan rows,
                StageImportStore.FrozenReadObservation.Joined read) {
            this.binding = binding;
            this.rows = rows;
            this.read = read;
        }

        public StageImportStore.StageWriteIntent binding() { return binding; }
        public StageImportRows.Plan rows() { return rows; }
        public StageImportStore.FrozenReadObservation.Joined read() { return read; }

        @Override public String toString() { return "FrozenStageNativeInput.Prepared[scope=REDACTED]"; }
    }

    /**
     * Rebuilds, but never submits, only the exact input whose frozen bytes were verified by its original Worker.
     * Reopening uses the retained key and original target, not a newly minted FILE address or catalog location.
     */
    public static Prepared prepare(StageImportStore store, StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor owner, ManagedFileCapabilityKeyring keys) {
        if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || !manifest.executionId().equals(owner.executionId())) {
            throw new IllegalArgumentException("Native Stage input requires the current exact Stage owner");
        }
        var observed = store.observeFrozenRead(manifest.importId(), manifest.sha256(), actor, owner);
        if (!(observed instanceof StageImportStore.FrozenReadObservation.Joined joined)) {
            throw new IllegalStateException("Native Stage input requires the original joined FILE receipt");
        }
        var exact = store.requireFrozenExactIntent(manifest.importId(), manifest.sha256(), actor, owner);
        var binding = exact.write();
        var copies = store.requireJoinedExactFiles(manifest.importId(), manifest.sha256(), actor, owner);
        var target = new StageImportRows.Target(binding.catalogName(), binding.schemaName(), binding.tableName(),
                binding.fileColumn());
        var plan = StageImportRows.replayExactPlan(manifest, copies, exact.rows(), keys, target);
        if (!binding.childExecutionId().equals(plan.childExecutionId())
                || !binding.sqlSha256().equals(plan.sqlSha256())
                || !binding.rowManifestSha256().equals(plan.rowManifestSha256())
                || !joined.rowManifestSha256().equals(plan.rowManifestSha256())
                || binding.expectedRows() != plan.rows().size()
                || plan.rows().stream().mapToLong(StageImportRows.FileRow::sizeBytes)
                        .reduce(0L, Math::addExact) != joined.bytes()) {
            throw new IllegalStateException("Native Stage input differs from the original frozen selection");
        }
        return new Prepared(binding, plan, joined);
    }
}
