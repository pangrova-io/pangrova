package org.pangrova.coordinator.file.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactRowInventory;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageFrozenNativeInputs;
import org.pangrova.query.api.session.StageImportWritePermit;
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
        private final StageImportManifest manifest;
        private final ExecutionAnchor owner;

        private Prepared(StageImportStore.StageWriteIntent binding, StageImportRows.Plan rows,
                StageImportStore.FrozenReadObservation.Joined read, StageImportManifest manifest,
                ExecutionAnchor owner) {
            this.binding = binding;
            this.rows = rows;
            this.read = read;
            this.manifest = manifest;
            this.owner = owner;
        }

        public StageImportStore.StageWriteIntent binding() { return binding; }
        public StageImportRows.Plan rows() { return rows; }
        public String backendSha256() { return manifest.backendSha256(); }
        public StageImportStore.FrozenReadObservation.Joined read() { return read; }

        /** Expected FILE values only; independent observation still owns source, version and fragment selection. */
        public StageExactRowInventory outputInventory() {
            return StageExactRowInventory.requireOriginal(rows, binding.rowManifestSha256(), binding.sqlSha256());
        }

        /** Projects immutable placement input, not permission to start the original child. */
        public StageImportWritePermit nativePermit(StageImportStore.FrozenNativeClaim claim) {
            if (!claim.childExecutionId().equals(binding.childExecutionId())
                    || !claim.readIssuanceId().equals(read.issued())
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                            claim.rowManifestSha256(), binding.rowManifestSha256())) {
                throw new IllegalArgumentException("Native FILE claim differs from the original prepared input");
            }
            var target = new StageImportWritePermit.FrozenNativeWriter(claim.workerId(),
                    claim.workerAdmissionDomainId().toString(), claim.workerIncarnationId().toString(),
                    claim.workerInventorySha256());
            return new StageImportWritePermit(manifest.importId(), binding.childExecutionId(), manifest.sha256(),
                    binding.rowManifestSha256(), binding.sqlSha256(), owner, binding.destinationTableId(),
                    binding.catalogName(), binding.schemaName(), binding.tableName(), binding.fileColumn(),
                    binding.physicalTableId(), binding.catalogIncarnation(), binding.catalogRevision(),
                    binding.baseVersion(), java.util.Optional.of(target));
        }

        @Override public String toString() { return "FrozenStageNativeInput.Prepared[scope=REDACTED]"; }
    }

    /**
     * Rebuilds, but never submits, only the exact input whose frozen bytes were verified by its original Worker.
     * Reopening uses the retained key and original target, not a newly minted FILE address or catalog location.
     */
    public static Prepared prepare(StageFrozenNativeInputs store, StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor owner, ManagedFileCapabilityKeyring keys) {
        return replay(store, manifest, actor, owner, keys, false);
    }

    /** Reconstructs only the already started original child for planner admission; it cannot start a new query. */
    public static Prepared requireStarted(StageFrozenNativeInputs store, StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor owner, ManagedFileCapabilityKeyring keys) {
        return replay(store, manifest, actor, owner, keys, true);
    }

    private static Prepared replay(StageFrozenNativeInputs store, StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor owner, ManagedFileCapabilityKeyring keys, boolean started) {
        if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || !manifest.executionId().equals(owner.executionId())) {
            throw new IllegalArgumentException("Native Stage input requires the current exact Stage owner");
        }
        var observed = store.observeFrozenRead(manifest.importId(), manifest.sha256(), actor, owner);
        if (!(observed instanceof StageImportStore.FrozenReadObservation.Joined joined)) {
            throw new IllegalStateException("Native Stage input requires the original joined FILE receipt");
        }
        var exact = started
                ? store.requireStartedFrozenWrite(manifest.importId(), manifest.sha256(), actor, owner)
                : store.requireCurrentFrozenWrite(manifest.importId(), manifest.sha256(), actor, owner);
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
        return new Prepared(binding, plan, joined, manifest, owner);
    }
}
