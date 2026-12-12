package org.pangrova.connector.runtime.classloader;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.validation.Preconditions;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;

/** A plugin-owned consumer of host contract values, packaged independently for the isolation test. */
public final class CommonSignatureContractFixture {
    private CommonSignatureContractFixture() {}

    public static StorageAddressingMode addressingMode(StorageType provider, boolean pathStyle, String explicit) {
        return StorageAddressingMode.resolve(provider, pathStyle, explicit);
    }

    public static ExactObjectRevision revision(ExactObjectRevision.Target target, String versionId) {
        return target.acknowledged(versionId);
    }

    public static ExactObjectRevision retainedRevision(RetainedIcebergSnapshot.Member member) {
        return member.revision();
    }

    public static ExactObjectRevision originalRevision(SourceCleanupAbsenceProof proof) {
        ExactObjectReclaimEvidence evidence = proof.observations().get(0);
        Preconditions.checkNotNull(evidence.observation(), "observation");
        Preconditions.checkNotNull(evidence.absenceReason(), "absence reason");
        return evidence.revision();
    }

    public static CdcSourceIncarnation physicalSource(CdcSourceCommitIdentity identity) {
        return identity.watermarkPolicy().orElseThrow().inventory().physicalSource();
    }

    public static CdcSourceInventory.PartitionExtent partition(CdcSourceCommitIdentity identity) {
        return identity.watermarkPolicy().orElseThrow().inventory().partitions().get(0);
    }
}
