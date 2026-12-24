package org.pangrova.coordinator.metadata;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.Genesis;
import org.pangrova.scheduler.api.enums.HealthState;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Signed release projection of one actual source scope and ABI49 inventory, not a storage permission. */
public record LanceBlobExtentQualification(String acceptanceSha256, String inventorySha256, String cohort,
        boolean retirementEnabled) {
    public LanceBlobExtentQualification(String acceptanceSha256, String inventorySha256, String cohort) {
        this(acceptanceSha256, inventorySha256, cohort, false);
    }
    private static final long UUID_VERSION_MASK = 0xffffffffffff0fffL;
    private static final long UUID_VERSION_EIGHT = 0x8000L;
    private static final long UUID_VARIANT_MASK = 0x3fffffffffffffffL;
    private static final long UUID_RFC_VARIANT = 0x8000000000000000L;

    public LanceBlobExtentQualification {
        if (!Sha256Digests.isSha256Hex(acceptanceSha256) || !Sha256Digests.isSha256Hex(inventorySha256)
                || cohort == null || !cohort.matches("LANCE:(S3|OSS):BLOB_EXTENT_ABI49_V1:[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Invalid original Blob extent qualification");
        }
    }

    /** Exact stable typed source scope, including provider and ABI profile. */
    public static String cohort(AcceptedSourceSnapshot source) {
        Objects.requireNonNull(source);
        return cohort(source.datasetUri(), LanceBlobExtentProfile.sourceScope(source));
    }

    /** The allocated version-zero source shares the first accepted version's signed scope. */
    static String cohort(Genesis creation) {
        Objects.requireNonNull(creation);
        return cohort(creation.datasetUri(), creation.stableScope().toByteArray());
    }

    static String cohort(org.pangrova.connector.api.metadata.OriginalBlobCreateScope source) {
        Objects.requireNonNull(source);
        return cohort(source.table().datasetUri(), LanceBlobExtentProfile.sourceScope(source));
    }

    private static String cohort(String datasetUri, byte[] stableScope) {
        String provider;
        if (datasetUri.startsWith("s3://")) {
            provider = "S3";
        } else if (datasetUri.startsWith("oss://")) {
            provider = "OSS";
        } else {
            throw new IllegalArgumentException("Original Blob extent requires versioned remote storage");
        }
        return "LANCE:" + provider + ":BLOB_EXTENT_ABI49_V1:" + HexFormat.of().formatHex(stableScope);
    }

    public boolean matches(AcceptedSourceSnapshot source) {
        return source.exactRevisionScopeSha256().length() == 64
                && (source.datasetUri().startsWith("s3://") || source.datasetUri().startsWith("oss://"))
                && cohort.equals(cohort(source));
    }

    boolean matches(Genesis creation) {
        return cohort.equals(cohort(creation));
    }

    boolean matches(org.pangrova.connector.api.metadata.OriginalBlobCreateScope source) {
        return cohort.equals(cohort(source));
    }

    /** Bind the already persisted original transaction UUID to one actual elected Worker incarnation. */
    public static UUID transaction(SourcePublicationReservation reservation, long timestampNanos,
            WorkerExecutionIdentity worker) {
        if (timestampNanos <= 0) throw new IllegalArgumentException("Invalid original extent timestamp");
        var hash = Sha256Digests.sha256();
        hash.update("pangrova.lance.blob.extent.worker.v1\0".getBytes(StandardCharsets.US_ASCII));
        hash.update(HexFormat.of().parseHex(reservation.fingerprint()));
        byte[] execution = reservation.executionId().getBytes(StandardCharsets.UTF_8);
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(execution.length).array());
        hash.update(execution);
        hash.update(ByteBuffer.allocate(Long.BYTES).putLong(timestampNanos).array());
        hash.update(UUID.fromString(worker.admissionDomainId()).toString().getBytes(StandardCharsets.US_ASCII));
        hash.update(UUID.fromString(worker.incarnationId()).toString().getBytes(StandardCharsets.US_ASCII));
        var digest = ByteBuffer.wrap(hash.digest());
        // RFC 9562 custom deterministic UUID, preserving 122 bits of the SHA256 worker-bound digest.
        long high = (digest.getLong() & UUID_VERSION_MASK) | UUID_VERSION_EIGHT;
        long low = (digest.getLong() & UUID_VARIANT_MASK) | UUID_RFC_VARIANT;
        return new UUID(high, low);
    }

    /** A release inventory authorizes neither new data nor an unregistered or same-process observer. */
    public List<WorkerInfo> eligible(List<WorkerInfo> workers) {
        var eligible = workers.stream().filter(worker -> worker.healthState() == HealthState.ACTIVE
                && worker.workerExecutionIdentity() != null && worker.copyTaskTlsPort() > 0
                && Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(), inventorySha256)
                && worker.capabilityInventory().getImmutableArtifactCacheCapacityBytes() > 0).toList();
        if (eligible.stream().map(WorkerInfo::workerExecutionIdentity).distinct().count() < 2) {
            throw new NativeDatasetWorkerUnavailableException();
        }
        return eligible;
    }
}
