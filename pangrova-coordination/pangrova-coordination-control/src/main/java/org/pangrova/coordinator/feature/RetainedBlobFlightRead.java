package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.RetainedBlobReadContract;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.RetainedBlobResultProof;
import org.pangrova.protocol.rest.task.RetainedBlobResultProofWire;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/** One server-prepared Blob selection, held by the existing Dataset snapshot read owner. */
record RetainedBlobFlightRead(TrainingDatasetSourceRetention.RetainedBlobSource source,
        RetainedBlobReadDetail prepared, TrainingDatasetReadService.BlobFlightRole admittedRelease,
        WorkerExecutionIdentity admittedWorker) {
    RetainedBlobFlightRead {
        Objects.requireNonNull(admittedRelease);
        Objects.requireNonNull(admittedWorker);
    }

    boolean supports(TrainingDatasetReadService.BlobFlightRole currentRelease, String workerId,
            WorkerExecutionIdentity worker, CapabilityInventory inventory) {
        return admittedRelease.equals(currentRelease) && admittedRelease.workerId().equals(workerId)
                && admittedWorker.equals(worker) && admittedRelease.supports(inventory);
    }

    RetainedBlobResultProof requireProof(TaskRequest original, ReadRequest lease, Instant now) {
        source.requireReadableAt(now);
        var manifest = ByteString.copyFrom(HexFormat.of().parseHex(lease.manifestSha256()));
        var deployment = source.context().deployment().descriptor();
        var catalog = requireFrozenSource(deployment, source.publication(),
                prepared.getSelection().getAcceptedSnapshot());
        var actual = RetainedBlobReadContract.requireSelectedTask(original, manifest, catalog);
        if (!prepared.equals(actual)) {
            throw new IllegalStateException("Original Blob result differs from its prepared retained source");
        }
        return RetainedBlobResultProofWire.facts(prepared);
    }

    static CatalogExecutionBinding requireFrozenSource(CatalogDescriptor deployment, AcceptedSourceSnapshot source,
            AcceptedSourceSnapshotRef prepared) {
        // Recreate the original complete deployment through the same factory
        // as the Native metadata port, never copy a fingerprint from the task.
        var catalog = CatalogExecutionBindingFactory.from(deployment);
        var expected = prepared.getClosureProfile()
                == LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK
                ? SourceSnapshotCodec.encodeExtent(source, catalog) : SourceSnapshotCodec.encode(source, catalog);
        if (!expected.equals(prepared)) {
            throw new IllegalStateException("Original Blob result differs from its prepared retained source");
        }
        return catalog;
    }
}
