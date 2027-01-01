package org.pangrova.worker.catalog;

import java.util.Optional;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.ProtectedLanceTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.*;
import org.pangrova.worker.task.admission.ProtectedLanceOriginal;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

/** Only after original Worker selection. Never available to the network or to another task role. */
public final class WorkerProtectedLanceRead {
    private WorkerProtectedLanceRead(){}
    public static TaskRequest prepare(SubmitTaskRequest submission, WorkerCatalogRuntime catalogs,
            WorkerAdmissionFences.CurrentOwner owner, ProtectedLanceOriginal originalRead){
        var selected=originalRead.binding();
        var task=submission.taskRequest();
        var roster=ProtectedLanceTaskContract.requireRoster(task);
        ProtectedLanceTaskContract.require(task,submission.taskApproval());
        if(catalogs==null || owner==null || submission.copySourceRead()!=null || task.getWorkerLocalStorageBindingsCount()!=0)throw denied();
        var original=roster.get(0);var fragment=original.getFileDetail().getScanPartition();
        var pin=ProtectedLanceTaskContract.Pin.decode(fragment.getProtectedLanceSqlPin());
        var uri=original.getOpaqueLocation();
        var issued = selected.requireIssued(CanonicalTaskAdmissionSeals.create(task), submission.taskApproval(), uri);
        // Existing official protected scalar reader owns S3. Do not borrow an OSS Blob role.
        if(!uri.startsWith("s3://") || !selected.manifest().getContentSha256().equals(fragment.getManifestSha256()))throw denied();
        WorkerNativeStorageTasks.requireCurrent(task,owner);originalRead.requireCurrent().run();
        try(var lease=catalogs.leaseControl(original.getCatalog(),task.getSecurity(),Optional.empty())){
            var storage=lease.storageBinding();
            if(storage==null || !storage.hasS3() || storage.hasOss() || !storage.getCatalog().equals(original.getCatalog())
                    || !storage.getTenantId().equals(task.getSecurity().getTenantId()) || !NativeStorageScopeResolver.isUnqualifiedRoute(storage))throw denied();
            WorkerStorageRevisionScope.requireSource(uri,selected.sourceScope(),storage);
            // The official managed prepare/commit protocol always produces V2 '_pangrova/prepared/<intent>.manifest'.
            // Source incarnation, generation, accepting revision and physical digest came from the same committed original.
            var accepted=AcceptedSourceSnapshotRef.newBuilder().setCatalog(original.getCatalog()).setTenantId(task.getSecurity().getTenantId())
                    .setTableId(original.getDataObjectId()).setTableGeneration(selected.generation()).setDatasetUri(uri).setVersion(pin.version())
                    .setManifestRelativePath(selected.manifest().getRelativePath()).setManifestSha256(fragment.getManifestSha256())
                    .setPhysicalSchemaSha256(fragment.getPhysicalSchemaSha256()).setSizeBytes(selected.manifest().getRevision().getSizeBytes())
                    .setNamingScheme("V2").setMembershipId(pin.fingerprint()).setAcceptedOriginCatalogRevision(original.getCatalog().getCatalogRevision())
                    .setExactRevisionScopeSha256(selected.sourceScope()).setClosureProfileValue(pin.mode()==2?2:0).build();
            var proof=ProtectedLanceScalarRead.newBuilder().setDatasetUri(uri).setPhysicalId(original.getDataObjectId())
                    .setGeneration(selected.generation()).setVersion(pin.version()).setExactRevisionScopeSha256(selected.sourceScope())
                    .setOriginalManifest(selected.manifest()).addAllOriginalData(selected.data()).addAllPhysicalProjection(selected.projection())
                    .setIssuedTaskSha256(issued)
                    .setWorkerEvidenceSha256(selected.evidenceSha256());
            originalRead.fieldIds().entrySet().stream().sorted(java.util.Map.Entry.comparingByValue()).forEach(f->
                    proof.addSourceFields(ProtectedLanceScalarRead.Field.newBuilder().setName(f.getKey()).setId(f.getValue())));
            var local=task.toBuilder().addWorkerLocalStorageBindings(storage);var exact=proof.build();
            if(exact.getSerializedSize()>128*1024 || (long)exact.getSerializedSize()*roster.size()>8L*1024*1024)throw denied();
            for(int i=0;i<roster.size();i++){
                var s=roster.get(i);var detail=s.getFileDetail();
                local.setSplits(i,s.toBuilder().setFileDetail(detail.toBuilder().setScanPartition(detail.getScanPartition()
                        .toBuilder().setAcceptedSnapshot(accepted).setProtectedLanceScalarRead(exact))));
            }
            originalRead.requireCurrent().run(); WorkerNativeStorageTasks.requireCurrent(task,owner);
            return local.build();
        }
    }
    private static SecurityException denied(){return new SecurityException("No original protected scalar task binding");}
}
