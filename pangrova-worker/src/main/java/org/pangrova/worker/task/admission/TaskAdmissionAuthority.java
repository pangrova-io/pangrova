package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

/**
 * Worker-side proof that an original canonical task was selected for this exact Worker
 * incarnation and its current Ready membership. Implementations must use one selected
 * authority channel and fail closed on unavailable, expired or foreign selection.
 */
@Internal
public interface TaskAdmissionAuthority {
    /**
     * Verifies the exact original task admission seal and returns its committed control epoch.
     *
     * @param seal exact canonical seal built from the original network task
     * @return verified original control epoch and proof expiry
     */
    TaskAdmissionProof verify(TaskAdmissionSealRequest seal);

    /** Checks only the original physical exit. Cannot produce a task or a control epoch. */
    interface CompactionExit extends TaskAdmissionAuthority {
        void requireCompactionSeal(TaskAdmissionSealRequest seal);
    }

    /** Local Ready signal for pre-enrollment placement only. It cannot establish an epoch or admit work. */
    interface Placement extends TaskAdmissionAuthority {
        boolean admissionOpen();
    }

    /** One original exchange task with its own issuing scope and active partition. */
    interface RemoteShuffle extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyRemoteShuffle(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Exact published Paimon snapshot authorized for raw reads. */
    interface PaimonRead extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyPaimonRead(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Original external Lance read under an active independently qualified registration. */
    interface LanceQuality extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyLanceQuality(TaskAdmissionSealRequest seal,ByteString approval);
        LanceQualityOriginal originalLanceQuality(org.pangrova.protocol.rest.task.SubmitTaskRequest request);
    }
    interface OrdinaryLance extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyOrdinaryLance(org.pangrova.protocol.rest.task.SubmitTaskRequest request);
        OrdinaryLanceOriginal originalOrdinaryLance(org.pangrova.protocol.rest.task.SubmitTaskRequest request);
    }

    interface Generation extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyGeneration(TaskAdmissionSealRequest seal, ByteString approval);
    }

    interface DatasetSnapshotScan extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyDatasetSnapshotScan(TaskAdmissionSealRequest seal,ByteString approval);
    }

    interface DatasetBlobFlight extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyDatasetBlobFlight(TaskAdmissionSealRequest seal, ByteString approval);
    }

    interface ProtectedLance extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyProtectedLance(TaskAdmissionSealRequest seal,ByteString approval);
        /** Worker-private physical source. An authority without its own observer/provider cannot issue one. */
        default ProtectedLanceOriginal originalProtectedLance(org.pangrova.protocol.rest.task.SubmitTaskRequest request) {
            throw new SecurityException("Missing enrolled protected Lance physical source");
        }
    }

    /** External registration uses a different purpose and may never receive the private SQL proof. */
    interface ExternalLance extends TaskAdmissionAuthority {
        /** Verify the current registration and the committed dispatch for this exact Worker. */
        TaskAdmissionProof verifyExternalLance(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Only this separate authority may select an approved managed Iceberg INSERT. */
    interface Materialization extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyMaterialization(TaskAdmissionSealRequest seal, ByteString approval);
    }

    interface IcebergWrite extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyIcebergWrite(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Certifies the model, its deployment revision and grant for one original task. */
    interface Embedding extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyEmbedding(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** The original external-write dispatch and ordinary Lance file inventory. */
    interface LanceOrdinary extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyLanceOrdinary(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** An authorized physical CDC interval and its selected writable Iceberg parent. */
    interface IcebergCdc extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyIcebergCdc(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** One exact live dispatch under a stream checkpoint and current maintenance owner. */
    interface RealtimeEvent extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyRealtimeEvent(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Only this authority may select an original unpublished Paimon INSERT. */
    interface PaimonWrite extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyPaimonWrite(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** A manual quality child must be joined to its original parent before execution. */
    interface Quality extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyQuality(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Read-only membership proof for an approved Iceberg task on a single exact object version. */
    interface MaterializationReader extends TaskAdmissionAuthority {
        TaskAdmissionProof verifyMaterializationReader(TaskAdmissionSealRequest seal, ByteString approval);
    }

    interface Iceberg extends TaskAdmissionAuthority {
        /** Verify the sealed original network read through the selected Worker membership. */
        TaskAdmissionProof verifyIceberg(TaskAdmissionSealRequest seal, ByteString approval);
    }

    /** Only implementations with independent table-free approval verification may accept those tasks. */
    interface TableFree extends TaskAdmissionAuthority {
        /** Verifies the exact detached approval against the original network seal and current Ready membership. */
        TaskAdmissionProof verifyTableFree(TaskAdmissionSealRequest seal, ByteString approval);
    }
}
