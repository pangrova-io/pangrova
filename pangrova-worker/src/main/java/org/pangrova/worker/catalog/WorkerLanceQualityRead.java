package org.pangrova.worker.catalog;

import java.util.Optional;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.LanceQualityTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.*;
import org.pangrova.worker.task.admission.LanceQualityOriginal;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

/** Only after original Worker selection. Never available to the network or to another task role. */
public final class WorkerLanceQualityRead {
    private WorkerLanceQualityRead(){}
    public static TaskRequest prepare(SubmitTaskRequest submission, WorkerCatalogRuntime catalogs,
            WorkerAdmissionFences.CurrentOwner owner, LanceQualityOriginal selected){
        var task=submission.taskRequest();
        var signed=LanceQualityTaskContract.require(task,submission.taskApproval());
        var body=signed.asReadOnlyByteBuffer();body.position(4);int purpose=Byte.toUnsignedInt(body.get());byte[] expression=new byte[32];body.get(expression);
        var roster=LanceQualityTaskContract.requireRoster(task,purpose,java.util.HexFormat.of().formatHex(expression));
        if(catalogs==null || owner==null || submission.copySourceRead()!=null || task.getWorkerLocalStorageBindingsCount()!=0)throw denied();
        var original=roster.get(0);var fragment=original.getFileDetail().getScanPartition();
        var pin=org.pangrova.protocol.catalog.LanceQualityPin.decode(fragment.getLanceQualityPin());
        var uri=original.getOpaqueLocation();
        var binding = selected.binding();
        var issued = binding.requireIssued(CanonicalTaskAdmissionSeals.create(task), submission.taskApproval(), uri);
        if (!binding.manifest().getContentSha256().equals(fragment.getManifestSha256())
                || !binding.manifest().getRelativePath().equals("_pangrova/prepared/" + pin.fingerprint() + ".manifest")) {
            throw denied();
        }
        WorkerNativeStorageTasks.requireCurrent(task,owner);selected.requireCurrent().run();
        try(var lease=catalogs.leaseControl(original.getCatalog(),task.getSecurity(),Optional.empty())){
            var storage=lease.storageBinding();
            if(storage==null || !storage.hasS3() || storage.hasOss() || !storage.getCatalog().equals(original.getCatalog())
                    || !storage.getTenantId().equals(task.getSecurity().getTenantId()) || !NativeStorageScopeResolver.isUnqualifiedRoute(storage))throw denied();
            WorkerStorageRevisionScope.requireSource(uri,binding.sourceScope(),storage);
            // The official managed prepare/commit protocol always produces V2 '_pangrova/prepared/<intent>.manifest'.
            // Source incarnation, generation, accepting revision and physical digest came from the same committed original.
            var accepted=AcceptedSourceSnapshotRef.newBuilder().setCatalog(original.getCatalog()).setTenantId(task.getSecurity().getTenantId())
                    .setTableId(original.getDataObjectId()).setTableGeneration(binding.generation()).setDatasetUri(uri).setVersion(pin.version())
                    .setManifestRelativePath(binding.manifest().getRelativePath()).setManifestSha256(fragment.getManifestSha256())
                    .setPhysicalSchemaSha256(fragment.getPhysicalSchemaSha256()).setSizeBytes(binding.manifest().getRevision().getSizeBytes())
                    .setNamingScheme("V2").setMembershipId(pin.fingerprint()).setAcceptedOriginCatalogRevision(original.getCatalog().getCatalogRevision())
                    .setExactRevisionScopeSha256(binding.sourceScope()).setClosureProfileValue(pin.blob() ? 2 : 0).build();
            var proof=OrdinaryLanceScalarRead.newBuilder().setDatasetUri(uri).setPhysicalId(original.getDataObjectId())
                    .setGeneration(binding.generation()).setVersion(pin.version()).setExactRevisionScopeSha256(binding.sourceScope())
                    .setOriginalManifest(binding.manifest()).addAllOriginalData(binding.data()).addAllPhysicalProjection(binding.projection())
                    .setIssuedTaskSha256(issued)
                    .setWorkerEvidenceSha256(binding.evidenceSha256());
            // Never invent native field IDs from ordinal positions: the official SDK reopens
            // the original schema from this exact manifest and resolves the sealed SQL projection by name.
            var local=task.toBuilder().addWorkerLocalStorageBindings(storage);var exact=proof.build();
            if(exact.getSerializedSize()>128*1024 || (long)exact.getSerializedSize()*roster.size()>8L*1024*1024)throw denied();
            for(int i=0;i<roster.size();i++){
                var s=roster.get(i);var detail=s.getFileDetail();
                local.setSplits(i,s.toBuilder().setFileDetail(detail.toBuilder().setScanPartition(detail.getScanPartition()
                        .toBuilder().setAcceptedSnapshot(accepted).setLanceQualityRead(exact))));
            }
            selected.requireCurrent().run(); WorkerNativeStorageTasks.requireCurrent(task,owner);
            return local.build();
        }
    }
    private static SecurityException denied(){return new SecurityException("No original quality scalar task binding");}
}
