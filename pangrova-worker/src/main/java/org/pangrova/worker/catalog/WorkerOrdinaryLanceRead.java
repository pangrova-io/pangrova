package org.pangrova.worker.catalog;

import java.util.Optional;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.*;
import org.pangrova.worker.task.admission.OrdinaryLanceOriginal;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;

/** Only after original Worker selection. Never available to the network or to another task role. */
public final class WorkerOrdinaryLanceRead {
    private WorkerOrdinaryLanceRead(){}
    public static TaskRequest prepare(SubmitTaskRequest submission, WorkerCatalogRuntime catalogs,
            WorkerAdmissionFences.CurrentOwner owner, OrdinaryLanceOriginal originalRead,
            NativeScalarReadTaskQualification scalarRole) {
        var task = submission.taskRequest();
        OrdinaryLanceScalarTaskContract.require(task,submission.taskApproval());
        if(catalogs==null || owner==null || submission.copySourceRead()!=null || task.getWorkerLocalStorageBindingsCount()!=0)throw denied();
        if (OrdinaryLanceScalarTaskContract.ossBtree(task)) {
            if (!(originalRead instanceof OrdinaryLanceOriginal.Btree read) || scalarRole == null) throw denied();
            read.requireIssued(task, submission.taskApproval());
            WorkerNativeStorageTasks.requireCurrent(task, owner);
            read.requireCurrent().run();
            var local = scalarRole.prepareOssBtree(task, catalogs);
            read.requireCurrent().run();
            WorkerNativeStorageTasks.requireCurrent(task, owner);
            return local;
        }
        if (!(originalRead instanceof OrdinaryLanceOriginal.Table table)) throw denied();
        var selected = table.binding();
        var roster = OrdinaryLanceScalarTaskContract.requireRoster(task);
        var original=roster.get(0);var fragment=original.getFileDetail().getScanPartition();
        var pin=org.pangrova.protocol.catalog.OrdinaryLanceScalarPin.decode(fragment.getOrdinaryLanceScalarPin());
        var uri=original.getOpaqueLocation();
        var issued = selected.requireIssued(CanonicalTaskAdmissionSeals.create(task), submission.taskApproval(), uri);
        if (!selected.manifest().getRelativePath().equals("_pangrova/prepared/" + pin.fingerprint() + ".manifest")
                || !selected.projection().equals(OrdinaryLanceScalarTaskContract.requirePlan(
                        task.getSubstraitPlan(), original.getSourceId()))) throw denied();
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
                    .setExactRevisionScopeSha256(selected.sourceScope()).setClosureProfileValue(0).build();
            var proof=OrdinaryLanceScalarRead.newBuilder().setDatasetUri(uri).setPhysicalId(original.getDataObjectId())
                    .setGeneration(selected.generation()).setVersion(pin.version()).setExactRevisionScopeSha256(selected.sourceScope())
                    .setOriginalManifest(selected.manifest()).addAllOriginalData(selected.data()).addAllPhysicalProjection(selected.projection())
                    .setIssuedTaskSha256(issued)
                    .setWorkerEvidenceSha256(selected.evidenceSha256());
            // Never invent native field IDs from ordinal positions: the official SDK reopens
            // the original schema from this exact manifest and resolves the sealed SQL projection by name.
            var local=task.toBuilder().addWorkerLocalStorageBindings(storage);var exact=proof.build();
            if(exact.getSerializedSize()>128*1024 || (long)exact.getSerializedSize()*roster.size()>8L*1024*1024)throw denied();
            for(int i=0;i<roster.size();i++){
                var s=roster.get(i);var detail=s.getFileDetail();
                local.setSplits(i,s.toBuilder().setFileDetail(detail.toBuilder().setScanPartition(detail.getScanPartition()
                        .toBuilder().setAcceptedSnapshot(accepted).setOrdinaryLanceScalarRead(exact))));
            }
            originalRead.requireCurrent().run(); WorkerNativeStorageTasks.requireCurrent(task,owner);
            return local.build();
        }
    }
    private static SecurityException denied(){return new SecurityException("No original protected scalar task binding");}
}
