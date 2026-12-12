package org.pangrova.connector.paimon;

import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

/** Once-only Worker submission of actual SDK drafts, borrowed from the durable original task authority. */
final class PaimonFixedAppendSubmission {
    private final OriginalSdkWriteAdmission.PaimonFixed admission;
    private final List<PaimonFixedAppendMessages.Prepared> buckets;
    private boolean started;

    PaimonFixedAppendSubmission(OriginalSdkWriteAdmission.PaimonFixed admission,
            List<PaimonFixedAppendMessages.Prepared> buckets) {
        this.admission = admission;
        this.buckets = buckets.stream().sorted(Comparator.comparingInt(PaimonFixedAppendMessages.Prepared::bucket))
                .toList();
        var slots = new HashSet<String>();
        var seenBuckets = new HashSet<Integer>();
        for (var bucket : this.buckets) {
            if (!seenBuckets.add(bucket.bucket()) || bucket.outputs().isEmpty()) {
                throw new IllegalArgumentException("Paimon fixed SDK bucket inventory differs");
            }
            for (var output : bucket.outputs()) {
                var target = admission.allocation().slot(bucket.bucket(), output.target().ordinal());
                if (target.bucket() != output.target().bucket() || !target.uri().equals(output.target().uri())
                        || !slots.add(target.uri())) {
                    throw new IllegalArgumentException("Paimon fixed SDK draft differs from original output slot");
                }
            }
        }
    }

    synchronized byte[] submit(PaimonTaskReadAccess authority, ObjectLocation location,
            ObjectStoreAccessorProvider owner) throws IOException {
        if (started) throw new IllegalStateException("Paimon original fixed submission cannot be repeated");
        started = true;
        authority.requireOriginal(admission);
        var allocation = admission.allocation();
        PaimonCatalogAppendSession.requireRetainedRoute(allocation.scope(), location);
        var storage = owner.accessor(location.profile());
        if (storage.storageType() != allocation.provider() || owner.storageType() != allocation.provider()
                || !storage.supportsExactVersionReads() || !storage.supportsReservedPut(location)) {
            throw new IOException("Paimon fixed output requires original exact provider route");
        }
        if (buckets.isEmpty()) throw new IOException("Nonempty original fixed writer produced no SDK output");
        var result = new ArrayList<PaimonFixedWorkerWriteReceipt.Bucket>();
        for (var bucket : buckets) {
            var outputs = new ArrayList<PaimonFixedWorkerWriteReceipt.Output>();
            var sorted = bucket.outputs().stream()
                    .sorted(Comparator.comparingInt(output -> output.target().ordinal())).toList();
            for (var output : sorted) {
                authority.requireOriginal(admission);
                var slot = allocation.slot(bucket.bucket(), output.target().ordinal());
                var draft = output.draft();
                String relative = slot.uri().substring(allocation.scope().tableRoot().length() + 1);
                if (!location.exactTarget(relative, draft.bytes()).equals(
                        storage.requireReservedPutTarget(location, relative, draft.bytes()))) {
                    throw new IOException("Paimon fixed target differs from original reserved provider route");
                }
                try (var input = draft.open()) {
                    var revision = storage.putReservedRevision(location, relative, input, draft.bytes(),
                            "application/octet-stream");
                    if (!relative.equals(location.requireRevisionPath(allocation.provider(), revision))
                            || revision.sizeBytes() != draft.bytes()) {
                        throw new IOException("Paimon fixed originating acknowledgement differs from authored bytes");
                    }
                    outputs.add(new PaimonFixedWorkerWriteReceipt.Output(slot.ordinal(),
                            new CatalogObjectMembership.ExactReceipt(slot.uri(), revision, draft.sha256())));
                }
            }
            result.add(new PaimonFixedWorkerWriteReceipt.Bucket(bucket.bucket(), outputs, bucket.sdkMessage(),
                bucket.primaryKeyEffect()));
        }
        return PaimonFixedWorkerWriteReceipt.issued(allocation, result).encode();
    }
}
