package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.file.importing.FrozenStageNativeInput;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.List;
import java.util.Objects;

/** Separate same-artifact Native SQL write qualification for one exact FILE input and durable target. */
@Internal
final class TrustedFrozenStageNativeChildRelease {
    private final TrustedExactStageRelease preparation;
    private final TrustedReleaseEvidence.VerifiedRole nativeWrite;
    private final String sourceScope;
    private final String targetCohort;
    private final TrustedExactStageRelease.FrozenNativeChild installed;

    TrustedFrozenStageNativeChildRelease(TrustedExactStageRelease preparation) {
        this.preparation = Objects.requireNonNull(preparation);
        installed = preparation.frozenNativeChild().orElseThrow(
                () -> new IllegalArgumentException("Native FILE child write was not installed"));
        var read = preparation.frozenRead().orElseThrow(
                () -> new IllegalArgumentException("Native FILE write requires the installed original read role"))
                .verified();
        sourceScope = preparation.requireSameFrozenRead(read);
        nativeWrite = installed.verified();
        targetCohort = nativeWrite.frozenNativeChildScopeSha256();
        requireIndependent(preparation.verified(), read, nativeWrite);
    }

    static void requireIndependent(TrustedReleaseEvidence.VerifiedRole prepared,
            TrustedReleaseEvidence.VerifiedRole read, TrustedReleaseEvidence.VerifiedRole nativeWrite) {
        if (!nativeWrite.acceptance().release().equals(read.acceptance().release())
                || !nativeWrite.observedArtifacts().equals(read.observedArtifacts())
                || sharesReport(nativeWrite, read) || sharesReport(nativeWrite, prepared)) {
            throw new IllegalArgumentException(
                    "Native FILE write requires separate acceptance for the same deployment");
        }
    }

    TrustedExactStageRelease preparation() { return preparation; }
    String acceptanceSha256() { return nativeWrite.acceptance().acceptanceSha256(); }

    WorkerInfo requireWorker(List<WorkerInfo> registered) {
        var matches = registered.stream().filter(worker -> worker.workerId().equals(installed.workerId())
                && worker.workerExecutionIdentity().equals(installed.execution())).toList();
        if (matches.size() != 1) {
            throw new IllegalStateException("Qualified Native FILE write Worker is not registered");
        }
        var worker = matches.get(0);
        if (worker.healthState() != HealthState.ACTIVE
                || !Sha256Digests.equalSha256(nativeWrite.observedArtifacts().inventorySha256(),
                        Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()))) {
            throw new IllegalStateException("Qualified Native FILE write Worker no longer matches its release");
        }
        return worker;
    }

    /** Check the signed target before creating a job, copying bytes or revealing an existing job. */
    void requireDestination(StageImportJobStore.Submission submission) {
        if (!Sha256Digests.equalSha256(sourceScope, submission.backendSha256())
                || !Sha256Digests.equalSha256(targetCohort,
                        TrustedExactStageRelease.nativeChildTargetScope(sourceScope, submission.destination()))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Stage import is outside the installed FILE destination");
        }
    }

    void requireTarget(String backend, StageImportStore.StageWriteIntent target,
            CapabilityInventory actualInventory) {
        CapabilityInventoryCodec.validate(actualInventory);
        if (!Sha256Digests.equalSha256(sourceScope, backend)
                || !Sha256Digests.equalSha256(targetCohort, targetScope(sourceScope, target))
                || !Sha256Digests.equalSha256(nativeWrite.observedArtifacts().inventorySha256(),
                        Sha256Digests.sha256Hex(actualInventory.toByteArray()))) {
            throw new IllegalStateException("Native FILE child differs from the independent accepted target or Worker");
        }
    }

    void require(FrozenStageNativeInput.Prepared input, String backend, CapabilityInventory actualInventory) {
        requireTarget(backend, input.binding(), actualInventory);
        if (!Sha256Digests.equalSha256(input.read().rowManifestSha256(), input.rows().rowManifestSha256())) {
            throw new IllegalStateException("Native FILE child differs from the original joined rows");
        }
    }

    static String targetScope(String sourceScope, StageImportStore.StageWriteIntent target) {
        var destination = new StageImportJobStore.Destination(target.destinationTableId(),
                new StageImportRows.Target(target.catalogName(), target.schemaName(), target.tableName(),
                        target.fileColumn()), target.physicalTableId(), target.catalogIncarnation(),
                target.catalogRevision(), target.baseVersion());
        return TrustedExactStageRelease.nativeChildTargetScope(sourceScope, destination);
    }

    private static boolean sharesReport(TrustedReleaseEvidence.VerifiedRole left,
            TrustedReleaseEvidence.VerifiedRole right) {
        return Sha256Digests.equalSha256(left.acceptance().acceptanceSha256(),
                right.acceptance().acceptanceSha256());
    }
}
