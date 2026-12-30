package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.lifecycle.QueryStateMachine;

/** Evidence of the same held SDK plan and one real, versioned data file. Not a generic SQL permission. */
record MetaOrdinaryDatasetScan(SelectedTableRead selected, IcebergInputReader.Target target,
        IcebergInputReader.Input input, MetaOrdinaryDatasetSnapshots.Pin pin,
        String planSha256, DataSplit split, String originalDatasetPlan, java.util.function.Supplier<IcebergInputReader.Input> reselect) implements QueryStateMachine.SelectedReadPlan {
    MetaOrdinaryDatasetScan {
        Sha256Digests.requireSha256(planSha256,"physical Dataset source plan");
        Sha256Digests.requireSha256(originalDatasetPlan,"published Dataset logical plan");
        if (selected.queryPin().orElseThrow()!=pin || input.nativeEvidence().isEmpty() || input.membershipSha256().isEmpty()
                || target.authorizationRevision()!=selected.authorizationRevision()
                || !selected.principal().equals(target.principal()) || !selected.tenant().equals(target.tenant())
                || !target.catalog().equals(selected.name().catalog()) || !target.schema().equals(selected.name().schema())
                || !target.table().equals(selected.name().table()) || input.rowFilter().isPresent()
                || !pin.columns().equals(input.columns().stream().map(IcebergInputReader.Column::name).toList())) {
            throw new SecurityException("Original ordinary Dataset physical source changed");
        }
        MetaTableReadAuthorization.Policy.require(selected,input);
        org.pangrova.protocol.source.ExactSourceReadContract.require(split);
    }

    @Override public SelectedTableRead selection(){return selected;}

    com.google.protobuf.ByteString approve(org.pangrova.protocol.v2.TaskRequest task,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,org.pangrova.coordinator.worker.WorkerInfo worker) {
        if(!org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task).equals(seal)
                || !task.getAttempt().getQueryOrJobId().equals(pin.queryId())
                || !selected.principal().equals(task.getSecurity().getPrincipal())
                || !selected.tenant().equals(task.getSecurity().getTenantId())
                || task.getSplitsCount()!=1 || !task.getSplits(0).equals(split) || task.getExchangeInputsCount()!=0
                || worker.workerExecutionIdentity()==null) throw new SecurityException("Changed original Dataset worker scan");
        var live=reselect.get();
        if (!live.uuid().equals(input.uuid()) || !live.metadataSha256().equals(input.metadataSha256())
                || !live.snapshot().equals(input.snapshot()) || !live.membershipSha256().equals(input.membershipSha256())
                || live.nativeEvidence().isEmpty() || !live.nativeEvidence().orElseThrow().originalObjectSha256()
                        .equals(input.nativeEvidence().orElseThrow().originalObjectSha256()))throw new SecurityException("Original Dataset source changed");
        var key=pin.dataset();
        var grant=new org.pangrova.protocol.catalog.DatasetSnapshotScanTask.Original(key.tenant(),key.catalog(),key.schema(),key.dataset(),
                key.version(),pin.source(),pin.lease(),pin.manifest(),input.uuid(),input.snapshot().snapshotId(),input.snapshot().headRevision(),
                com.google.protobuf.ByteString.fromHex(input.snapshot().headSha256()),
                com.google.protobuf.ByteString.fromHex(input.membershipSha256().orElseThrow()),com.google.protobuf.ByteString.fromHex(input.metadataSha256()),
                com.google.protobuf.ByteString.fromHex(originalDatasetPlan),com.google.protobuf.ByteString.fromHex(planSha256),
                org.pangrova.protocol.catalog.DatasetSnapshotScanTask.hash(split.toByteString()),
                org.pangrova.protocol.catalog.DatasetSnapshotScanTask.hash(worker.capabilityInventory().toByteString()));
        grant.requireTask(task);return grant.prefix();
    }
}
