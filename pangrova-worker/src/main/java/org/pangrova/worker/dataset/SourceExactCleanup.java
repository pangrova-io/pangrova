package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.source.SourceCleanupCodec;
import org.pangrova.protocol.v2.CleanupSourceObjectsRequest;
import org.pangrova.protocol.v2.CleanupSourceObjectsResult;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;

import java.io.IOException;

/** Qualified exact winner-sidecar cleanup enters only the existing filesystem provider SPI. */
final class SourceExactCleanup {
    private SourceExactCleanup() {}

    static byte[] execute(CleanupSourceObjectsRequest request, ObjectStoreExecutionBinding storage,
            Runnable requireOwner) throws IOException {
        var batch = SourceCleanupCodec.decodeExact(request);
        if (!request.getCatalog().equals(storage.getCatalog())
                || !request.getSecurity().getTenantId().equals(storage.getTenantId())) {
            throw new SecurityException("Typed cleanup differs from admitted catalog or tenant");
        }
        var location = WorkerStorageRevisionScope.sourceLocation(request.getDatasetUri(),
                request.getExactRevisionScopeSha256(), storage);
        try (var provider = ObjectStoreProviders.open(location.profile().type(),
                SourceExactCleanup.class.getClassLoader())) {
            reclaim(batch, location, provider.accessor(location.profile()), requireOwner);
        }
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(
                CleanupSourceObjectsResult.newBuilder().setCleanupId(batch.cleanupId())
                        .setObjectsSha256(request.getObjectsSha256())
                        .setExactReceiptSha256(request.getExactReceiptSha256())
                        .setDeletedCount(batch.objects().size()).setSdkJoined(true).build())).build().toByteArray();
    }

    /** Shared implementation seam; all members are checked against the admitted location before any I/O. */
    static void reclaim(SourceCleanupBatch batch, ObjectLocation location, ObjectStoreAccessor accessor,
            Runnable requireOwner) throws IOException {
        if (!Sha256Digests.equalSha256(location.revisionScopeSha256(), batch.exactRevisionScopeSha256())) {
            throw new SecurityException("Typed cleanup route differs from original winner receipts");
        }
        for (int i = 0; i < batch.objects().size(); i++) {
            var object = batch.objects().get(i);
            var expected = location.exactRevision(object.relativePath(), object.s3VersionId(), object.sizeBytes());
            if (!expected.equals(batch.exactRevisions().get(i))) {
                throw new SecurityException("Typed cleanup object escapes original provider route");
            }
        }
        for (int i = 0; i < batch.objects().size(); i++) {
            requireOwner.run();
            accessor.reclaimRevision(location, batch.exactRevisions().get(i),
                    batch.objects().get(i).winnerChecksumSha256());
        }
        requireOwner.run();
    }

}
