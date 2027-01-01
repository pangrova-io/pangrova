package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.TaskRequest;

/** Private to the authorized Worker task. Returns only elected scalar data-file receipts,
 * never an extent pack, external media object, transaction, frame or raw payload. */
public final class LanceProtectedScalarSource {
    private LanceProtectedScalarSource() {}
    @FunctionalInterface public interface ExactFrameReader {
        byte[] read(ObjectRef original) throws IOException;
    }
    public static List<ObjectRef> selected(TaskRequest task, ByteString approval, ByteString workerInput,
            ExactFrameReader frames, Runnable requireCurrent) throws IOException {
        // Require both the exact executable plan and the typed, separately selected PLW evidence.
        var original=LanceProtectedTask.evidence(task,approval,workerInput);
        requireCurrent.run();
        if(original.history().isEmpty())return original.data();
        return selectedBlob(task,original.policy().policy().source(),original.manifest(),original.history(),frames,requireCurrent);
    }

    // Called only after the role owner verified the task and decoded its own restricted evidence.
    static List<ObjectRef> selectedBlob(TaskRequest task, SourcePublicationIntentCodec.SourceIdentity source,
            ObjectRef manifestReceipt, List<LanceProtectedTask.OriginalFrame> history,
            ExactFrameReader frames, Runnable requireCurrent) throws IOException {
        if(history.isEmpty())throw denied();
        var physical=task.getSplits(0).getFileDetail().getScanPartition().getPhysicalSchemaSha256();
        var catalog=task.getSplits(0).getCatalog();var out=new ArrayList<ObjectRef>();
        var paths=new HashSet<String>();var fp="";ByteString pack=ByteString.EMPTY;ObjectRef priorManifest=null;
        for(var entry:history){
            var frame=entry.object();requireCurrent.run();byte[] bytes=frames.read(frame);requireCurrent.run();
            if(bytes.length!=frame.revision().sizeBytes() || !Sha256Digests.matchesSha256(bytes,frame.contentSha256()))throw denied();
            var selected=LanceBlobCandidateSelection.parseFrom(bytes);
            if(!java.util.Arrays.equals(bytes,selected.toByteArray()) || !selected.getUnknownFields().asMap().isEmpty())throw denied();
            LanceBlobCandidateCodec.extentSelection(selected);
            var inventory=LanceBlobExtentStageSeal.storedInventory(selected.getInventory().toByteArray());
            var root=inventory.getProducerExtentRoot();
            if(inventory.getVersion()!=entry.version() || !sha(inventory.getPublicationIntentSha256()).equals(entry.fingerprint())
                    || !physical.getDigest().equals(inventory.getPhysicalSchemaSha256()) || inventory.getRows()<1
                    || inventory.getBlobFieldIdsCount()!=1 || root.getBlobFieldId()!=inventory.getBlobFieldIds(0)
                    || root.getVersion()!=entry.version() || root.getRows()!=inventory.getRows()
                    || !root.getPublicationIntentSha256().equals(inventory.getPublicationIntentSha256())
                    || !root.getParentPackSha256().equals(pack)
                    || !selected.hasManifest() || !selected.hasExtentPack()
                    || selected.hasCreateReservation()!=(entry.version()==1) || selected.hasAppendBase()==selected.hasCreateReservation())throw denied();
            if(selected.hasCreateReservation()){
                var creation=selected.getCreateReservation();
                if(!creation.getTenantId().equals(source.tenant()) || !creation.getTableId().equals(source.tableId())
                        || creation.getTableGeneration()!=source.generation() || creation.hasBaseSnapshot()
                        || !sha(creation.getExactRevisionScopeSha256()).equals(source.exactStorageScopeSha256()))throw denied();
                var origin=new LanceBlobExtentStageSeal.Genesis(catalog,creation,source.datasetUri(),physical.getDigest());
                LanceBlobExtentProfile.requireGenesisRoot(root,origin);
            }else{
                var previous=selected.getAppendBase().getSnapshot();
                if(selected.getAppendBase().getClosureProfileValue()!=2 || !previous.getCatalog().equals(catalog)
                        || previous.getVersion()!=entry.version()-1 || !previous.getMembershipId().equals(fp)
                        || !previous.getTenantId().equals(source.tenant()) || !previous.getTableId().equals(source.tableId())
                        || previous.getTableGeneration()!=source.generation() || !previous.getDatasetUri().equals(source.datasetUri())
                        || !sha(previous.getExactRevisionScopeSha256()).equals(source.exactStorageScopeSha256())
                        || !previous.getPhysicalSchemaSha256().equals(physical) || priorManifest==null
                        || !sha(previous.getManifestSha256().getDigest()).equals(priorManifest.contentSha256()))throw denied();
            }
            var manifest=receipt(source,selected.getManifest());
            if(!selected.getManifest().getRelativePath().equals("_pangrova/prepared/"+entry.fingerprint()+".manifest")
                    || !manifest.contentSha256().equals(entry.manifestSha256())
                    || entry.version()==history.size() && !manifest.equals(manifestReceipt))throw denied();
            var data=selected.getDataAndMediaList().iterator();boolean present=false;
            for(var member:inventory.getMembersList()){
                if(member.getRole()!=Member.Role.DATA && member.getRole()!=Member.Role.MEDIA)continue;
                if(!data.hasNext())throw denied();var next=data.next();var r=receipt(source,next);
                if(!member.getRelativePath().equals(next.getRelativePath()) || !member.getSha256().equals(next.getContentSha256().getDigest())
                        || member.getSizeBytes()!=r.revision().sizeBytes())throw denied();
                if(member.getRole()==Member.Role.DATA){
                    String path=next.getRelativePath();
                    if(!path.startsWith("data/") || !path.endsWith(".lance") || !paths.add(path) || out.size()>=256)throw denied();
                    out.add(r);present=true;
                }else if(!next.getRelativePath().startsWith("_blobs/"))throw denied();
            }
            if(data.hasNext() || !present)throw denied();
            // Compare the already accepted ancestry hash, do not open or expose the pack.
            pack=selected.getExtentPack().getContentSha256().getDigest();sha(pack);
            fp=entry.fingerprint();priorManifest=manifest;
        }
        requireCurrent.run();
        if(out.isEmpty())throw denied();
        return List.copyOf(out);
    }
    private static ObjectRef receipt(SourcePublicationIntentCodec.SourceIdentity source,LanceReadObjectReceipt proof){
        var path=proof.getRelativePath();
        org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(path);
        var uri=java.net.URI.create(source.datasetUri());var revision=ObjectRevisionCodec.decode(proof.getRevision());
        if(!proof.getUnknownFields().asMap().isEmpty() || !proof.hasRevision() || !proof.hasContentSha256()
                || !proof.getContentSha256().getUnknownFields().asMap().isEmpty()
                || proof.getContentSha256().getAlgorithm()!=Checksum.Algorithm.ALGORITHM_SHA256
                || !revision.scopeSha256().equals(source.exactStorageScopeSha256())
                || !revision.objectKey().equals(uri.getRawPath().substring(1)+"/"+path)
                || !revision.matchesLocation(source.datasetUri()+"/"+path,revision.sizeBytes()))throw denied();
        return new ObjectRef(revision,sha(proof.getContentSha256().getDigest()));
    }
    private static String sha(ByteString digest){
        if(digest.size()!=32 || digest.equals(ByteString.copyFrom(new byte[32])))throw denied();
        return HexFormat.of().formatHex(digest.toByteArray());
    }
    private static SecurityException denied(){return new SecurityException("Different protected Lance original scalar source");}
}
