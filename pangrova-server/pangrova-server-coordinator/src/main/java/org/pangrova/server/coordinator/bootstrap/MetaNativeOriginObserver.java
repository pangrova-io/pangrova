package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.ManagedFormatIntentCodec;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;

/**
 * The independently enrolled observer's read-only, versioned proof-store role. Never a table or
 * backup role.
 */
record MetaNativeOriginObserver(
        SourcePublicationAuthorityClient client,
        ObjectLocation location,
        ObjectStoreAccessorProvider provider,
        long byteBudget) {
    SourcePublicationAuthorityClient.Mutation observe(
            ManagedFormatIntentCodec.PolicyInstall reserved,
            long revision,
            Instant deadline,
            MetaCallDeadline workflow)
            throws IOException {
        var plan = client.readNativeOrigin(reserved, revision, deadline, workflow);
        var type = StorageObjectScope.requireRemoteProvider(plan.proofRoot());
        var uri = java.net.URI.create(plan.proofRoot());
        if (provider.storageType() != type
                || location.profile().type() != type
                || !uri.getHost().equalsIgnoreCase(location.profile().bucket())
                || !uri.getPath().substring(1).equals(location.baseKey())
                || !Sha256Digests.equalSha256(plan.scopeSha256(), location.revisionScopeSha256())) {
            throw new SecurityException(
                    "Configured observer is not the signed native proof namespace");
        }
        var store = provider.accessor(location.profile());
        if (store.storageType() != type || !store.supportsExactVersionReads()) {
            throw new IOException("Original native proof-store version reads unavailable");
        }
        var witness =
                plan.witnessOriginalBytes(
                        byteBudget,
                        workflow::requireLive,
                        ref -> {
                            // Recheck the current human reservation and observer enrollment before
                            // each object.
                            client.readNativeOrigin(reserved, revision, deadline, workflow);
                            var r = ref.revision();
                            String path = location.requireRevisionPath(type, r);
                            var actual = store.statRevision(location, r);
                            if (!path.equals(actual.path())
                                    || r.sizeBytes() != actual.size()
                                    || !r.versionId().equals(actual.immutableVersionId())) {
                                throw new IOException(
                                        "Original native observer version or length changed");
                            }
                            return ExactObjectRangeTransfer.streamRevisionTo(
                                    store,
                                    location,
                                    r,
                                    4L * 1024 * 1024,
                                    OutputStream.nullOutputStream(),
                                    n -> workflow.requireLive(),
                                    n -> workflow.requireLive(),
                                    workflow::requireLive);
                        });
        // Revalidated by the existing source mutation under observer mTLS, not a self-installed
        // policy.
        var call =
                client.originalNativePolicy(
                        witness, ManagedFormatIntentCodec.inspectionOperation(witness), deadline);
        return client.mutate(call, workflow);
    }
}
