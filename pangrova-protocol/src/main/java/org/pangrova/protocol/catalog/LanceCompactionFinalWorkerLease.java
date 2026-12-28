package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/** Exact assignment facts to bind a durable invocation, not proof of Worker authentication or task drain. */
@Internal
public record LanceCompactionFinalWorkerLease(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs,
        Target producer, Target observer, LanceFinalizationRole role, long readBytes, long memoryBytes,
        @JsonInclude(JsonInclude.Include.NON_NULL)
        LanceCompactionAuthority.StageSource.BTreeContributor indexedContributor,
        @JsonInclude(JsonInclude.Include.NON_DEFAULT) long indexedSpillBytes) {
    public LanceCompactionFinalWorkerLease(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs,
            Target producer, Target observer, LanceFinalizationRole role, long readBytes, long memoryBytes) {
        this(owner, controlEpoch, deadlineEpochMs, producer, observer, role, readBytes, memoryBytes, null, 0);
    }

    public LanceCompactionFinalWorkerLease(ExecutionAnchor owner, long controlEpoch, long deadlineEpochMs,
            Target producer, Target observer, LanceFinalizationRole role, long readBytes, long memoryBytes,
            LanceCompactionAuthority.StageSource.BTreeContributor indexedContributor) {
        this(owner, controlEpoch, deadlineEpochMs, producer, observer, role, readBytes, memoryBytes,
                indexedContributor, 0);
    }

    public record Target(String workerId, WorkerExecutionIdentity identity) {
        public Target {
            if (workerId == null || workerId.isBlank()) {
                throw new IllegalArgumentException("Original Lance finalization requires a registered Worker");
            }
            Objects.requireNonNull(identity);
        }
    }

    public LanceCompactionFinalWorkerLease {
        Objects.requireNonNull(owner);
        Objects.requireNonNull(producer);
        Objects.requireNonNull(observer);
        Objects.requireNonNull(role);
        validateIndexedSpill(indexedContributor, role, indexedSpillBytes);
        if (controlEpoch <= 0 || deadlineEpochMs <= owner.acquiredAt().toEpochMilli()
                || deadlineEpochMs > owner.expiresAt().toEpochMilli()
                || readBytes <= 0 || readBytes == Long.MAX_VALUE || memoryBytes <= 0 || memoryBytes == Long.MAX_VALUE
                || producer.workerId().equals(observer.workerId())
                || producer.identity().admissionDomainId().equals(observer.identity().admissionDomainId())
                || producer.identity().incarnationId().equals(observer.identity().incarnationId())) {
            throw new IllegalArgumentException("Lance finalization needs distinct Workers and a finite original lease");
        }
    }

    private static void validateIndexedSpill(
            LanceCompactionAuthority.StageSource.BTreeContributor indexedContributor,
            LanceFinalizationRole role, long indexedSpillBytes) {
        if (indexedSpillBytes < 0 || indexedSpillBytes > LanceScalarIndexProposal.MAX_INDEX_BYTES
                || (indexedSpillBytes != 0
                    && (indexedContributor == null || role != LanceFinalizationRole.PRODUCER))) {
            throw new IllegalArgumentException("Only the assigned BTree producer can hold original remap spill");
        }
    }

    public Target target() {
        return role == LanceFinalizationRole.PRODUCER ? producer : observer;
    }

    /** Catalog transactions already carry the complete authenticated target. */
    public void requireLocal(Target registered) {
        requireLocal(registered.workerId(), registered.identity());
    }

    /** Both values come from live authenticated registration, never from request payload alone. */
    public void requireLocal(String registeredWorker, WorkerExecutionIdentity live) {
        if (!target().workerId().equals(registeredWorker) || !target().identity().equals(live)) {
            throw new IllegalStateException("Lance finalization is not assigned to this Worker incarnation");
        }
    }

    /** Stable original request identity; renewals do not silently extend its bound deadline or grant. */
    public String digest(CompactionPlanningRequest request, LanceCompactionAuthority.Admission admission,
            LanceCompactionAuthority.FinalIdentity publication, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        if (!request.key().equals(admission.source().table().key())
                || !request.principal().equals(admission.principal())) {
            throw new IllegalArgumentException("Lance finalization differs from its original invocation");
        }
        return digest(request, LanceFinalizationReadPlan.from(admission), publication, original, profile);
    }

    /** Computes the identical original invocation digest without requiring a mutable Worker catalog row. */
    public String digest(CompactionPlanningRequest request, LanceFinalizationReadPlan readPlan,
            LanceCompactionAuthority.FinalIdentity publication, LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        var plan = readPlan.plan();
        var accepted = readPlan.source();
        if (!request.run().equals(plan.run()) || !request.table().equals(plan.table())
                || !request.budget().equals(plan.budget()) || !request.tenant().equals(accepted.tenant())
                || !request.run().runId().equals(publication.transactionId())
                || !owner.executionId().equals(publication.transactionId().toString())
                || !publication.root().equals(accepted.datasetUri())
                || !Sha256Digests.equalSha256(publication.scopeSha256(), accepted.exactRevisionScopeSha256())
                || deadlineEpochMs > request.deadlineEpochMs()
                || profile.nativeBytes() > memoryBytes
                || profile.nativeBytes() > plan.budget().maxWorkingSetBytesPerGroup()
                || !original.accepted().equals(SourceSnapshotCodec.encode(accepted, request.catalog()))) {
            throw new IllegalArgumentException("Lance finalization differs from its original invocation");
        }
        requireContributor(original, accepted.datasetUri(), plan.budget().maxOutputBytesPerGroup());
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {"pangrova.lance.finalization.original.v1", owner.executionId(),
                owner.ownerId(), owner.ownerIncarnation(), Long.toString(owner.fencingToken()),
                Long.toString(controlEpoch),
                Long.toString(deadlineEpochMs), Long.toString(readBytes), Long.toString(memoryBytes), role.name(),
                producer.workerId(), producer.identity().admissionDomainId(), producer.identity().incarnationId(),
                observer.workerId(), observer.identity().admissionDomainId(), observer.identity().incarnationId(),
                plan.identity().admissionSha256(), request.catalogSha256(), request.securitySha256(),
                publication.intentSha256(), Long.toString(publication.timestampEpochNanos()), publication.root(),
                publication.scopeSha256(), publication.manifestUri(), publication.transactionUri(),
                original.completeMembershipSha256(), Sha256Digests.sha256Hex(original.accepted().toByteArray()),
                Sha256Digests.sha256Hex(original.orderedReceipts().get(0).toByteArray()),
                Long.toString(readPlan.tableRevision()), profile.reference()}) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        original.btreeContributor().ifPresent(index -> {
            Sha256Digests.updateUtf8Frame(digest, "btree-finalization-v1");
            Sha256Digests.updateUtf8Frame(digest, index.segment().toString());
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(index.fieldId()));
            Sha256Digests.updateUtf8Frame(digest, index.membershipSha256());
            if (indexedSpillBytes != 0) {
                Sha256Digests.updateUtf8Frame(digest, "indexed-spill-v1");
                Sha256Digests.updateUtf8Frame(digest, Long.toString(indexedSpillBytes));
            }
        });
        return HexFormat.of().formatHex(digest.digest());
    }
    /** The only disk grant for a new indexed proposal is the originally issued producer allowance. */
    public void requireIndexedSpill(long bytes) {
        if (bytes <= 0 || bytes > indexedSpillBytes) {
            throw new IllegalArgumentException("Lance indexed output exceeds its original producer spill grant");
        }
    }

    private void requireContributor(LanceCompactionAuthority.StageSource original, String location, long outputBytes) {
        if (indexedSpillBytes > outputBytes
                || !original.btreeContributor().equals(Optional.ofNullable(indexedContributor))
                || (indexedContributor != null && !location.startsWith("s3://"))) {
            throw new IllegalArgumentException("Lance finalization contributor differs from its original invocation");
        }
    }

}
