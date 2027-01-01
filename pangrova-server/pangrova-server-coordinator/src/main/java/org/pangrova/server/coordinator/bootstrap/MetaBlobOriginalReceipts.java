package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Function;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier;
import org.pangrova.protocol.catalog.NativeLanceBlobCodec;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.meta.v1.LanceBlobAppendMember;
import org.pangrova.protocol.meta.v1.LanceBlobAppendOriginal;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobMemberProof;

/** Private bounded original receipts under the same current and elected SQL append allocation.
 * The observer pointer never leaves this owner. Only the requested, root-verified member is returned. */
final class MetaBlobOriginalReceipts implements org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.ElectedExtentReceipts {
    @FunctionalInterface interface Select {
        LanceDeclarationClient.AppendRead original(long version,java.util.Optional<LanceBlobExtentPriorNeed> ancestor,
                java.util.Optional<LanceBlobAppendMember> member);
    }
    private final MetaSourceObjects frames;
    private final Select select;
    private final LanceDeclarationClient.Observed base;
    private final SourceExactClosureAuthority.ExtentReadSnapshot held;
    private final Function<LanceDeclarationClient.Observed,SourceExactClosureAuthority.ExtentReadSnapshot> reopen;
    private final Runnable live;
    private final MetaCallDeadline workflow;

    MetaBlobOriginalReceipts(CoordinatorMetaRuntime runtime,MetaBlobSourceElection.Allocated original,
            LanceDeclarationClient.Name name,LanceDeclarationClient.Observed base,SourceExactClosureAuthority.ExtentReadSnapshot held,
            Function<LanceDeclarationClient.Observed,SourceExactClosureAuthority.ExtentReadSnapshot> reopen,Runnable live,MetaCallDeadline workflow) {
        this.frames=original.frames();this.base=base;this.held=held;this.reopen=reopen;this.live=live;this.workflow=workflow;
        select=(version,ancestor,member)->{
            live.run();workflow.requireLive();
            var selected=LanceBlobAppendOriginal.newBuilder().setExecutionId(original.write().owner().anchor().executionId())
                    .setCurrentWriteFingerprint(hex(original.write().fingerprint())).setAllocationSha256(hex(original.allocationSha256()))
                    .setSourceVersion(version).setSourceFingerprint(hex(held.snapshot().reference().membershipId()));
            ancestor.ifPresent(need->selected.setExpectedPackReceiptSha256(need.getReceiptSha256()));member.ifPresent(selected::setMember);
            var result=runtime.sourcePublicationAuthority().lanceDeclarations().originalAppend(runtime.sourceActor(original.deadline()),
                    name,base,original.write(),original.allocationSha256(),selected.build(),original.deadline(),workflow);
            live.run();return result;
        };
    }

    MetaBlobOriginalReceipts(CoordinatorMetaRuntime runtime,org.pangrova.metastore.client.LanceBlobReaderClient.Pin pin,
            MetaSourceObjects frames,LanceDeclarationClient.Observed base,SourceExactClosureAuthority.ExtentReadSnapshot held,
            Function<LanceDeclarationClient.Observed,SourceExactClosureAuthority.ExtentReadSnapshot> reopen,Runnable live,
            java.time.Instant deadline,MetaCallDeadline workflow) {
        this.frames=frames;this.base=base;this.held=held;this.reopen=reopen;this.live=live;this.workflow=workflow;
        if (!pin.request().uuid().equals(base.uuid()) || pin.request().snapshot()!=base.version())throw invalid();
        select=(version,ancestor,member)->{
            live.run();workflow.requireLive();
            var claim=ancestor.map(need->org.pangrova.protocol.meta.v1.LanceBlobReaderAncestor.newBuilder().setSourceVersion(version)
                    .setExpectedPackReceiptSha256(need.getReceiptSha256()).build());
            var result=runtime.sourcePublicationAuthority().lanceDeclarations().originalReader(runtime.sourceActor(deadline),
                    pin,base.physicalId(),base.uri(),claim,member,deadline,workflow);
            live.run();return result;
        };
    }

    MetaBlobOriginalReceipts(MetaSourceObjects frames,LanceDeclarationClient.Observed base,
            SourceExactClosureAuthority.ExtentReadSnapshot held,Function<LanceDeclarationClient.Observed,SourceExactClosureAuthority.ExtentReadSnapshot> reopen,
            Select select,Runnable live,MetaCallDeadline workflow) {
        this.frames=frames;this.base=base;this.held=held;this.reopen=reopen;this.select=select;this.live=live;this.workflow=workflow;
    }
    @Override public LanceBlobExtentPackReference ancestor(CatalogExecutionBinding catalog,LanceBlobExtentPriorNeed need) {
        if (!need.getUnknownFields().asMap().isEmpty() || need.getVersion()<=0 || need.getVersion()>=base.version()
                || need.getReceiptSha256().size()!=32) throw invalid();
        var row=select.original(need.getVersion(),java.util.Optional.of(need),java.util.Optional.empty());
        var result=NativeLanceBlobCodec.extentPackReference(reopen.apply(row.creator()),catalog,true);
        if (!ByteString.copyFrom(org.pangrova.common.crypto.Sha256Digests.sha256().digest(result.getPack().toByteArray()))
                .equals(need.getReceiptSha256())) throw invalid();
        return result;
    }

    @Override public SourceExactClosureAuthority.ExtentSelectedMembers members(List<LanceBlobMemberProof> proofs) {
        if (proofs.size()>256) throw invalid();
        var receipts=proofs.stream().map(this::member).toList();
        var result=new SourceExactClosureAuthority.ExtentSelectedMembers(held,proofs,receipts);
        live.run();return result;
    }

    private ExactReceipt member(LanceBlobMemberProof proof) {
        var reference=held.snapshot().reference();
        LanceBlobMemberProofVerifier.requireShape(reference,proof);
        var request=LanceBlobAppendMember.newBuilder()
                .setCreatedVersion(proof.getCreatedVersion()).setCreatedFingerprint(proof.getCreatedIntentSha256())
                .setRelativePath(proof.getRelativePath()).setRole(proof.getRole()).setSparseProof(proof.getSparseProof()).build();
        var selected=select.original(proof.getCreatedVersion(),java.util.Optional.empty(),java.util.Optional.of(request));var ptr=selected.frame().orElseThrow();
        var creator=selected.creator().blobParent().orElseThrow();
        try {
            if (!frames.location().requireRevisionPath(frames.provider().storageType(),ptr.revision())
                    .equals(creator.fingerprint()+"/"+ptr.contentSha256()+".pb")) throw invalid();
            var bytes=frames.read(ptr.revision(),ptr.contentSha256(),400*1024,workflow,live);
            var frame=LanceBlobCandidateSelection.parseFrom(bytes);
            if (!Arrays.equals(frame.toByteArray(),bytes) || !frame.getUnknownFields().asMap().isEmpty()
                    || !frame.hasInventory() || !frame.getInventory().getPublicationIntentSha256().equals(proof.getCreatedIntentSha256())
                    || !frame.getManifest().getContentSha256().getDigest().equals(hex(creator.manifest().sha256()))
                    || !ObjectRevisionCodec.decode(frame.getManifest().getRevision()).equals(creator.manifest().revision())
                    || !LanceBlobCandidateCodec.extentSelection(frame).wireSelection().equals(frame)) throw invalid();
            var inventory=frame.getInventory().getMembersList().stream()
                    .filter(m->m.getRelativePath().equals(proof.getRelativePath())).toList();
            var matches=frame.getDataAndMediaList().stream().filter(r->r.getRelativePath().equals(proof.getRelativePath())).toList();
            if (inventory.size()!=1 || matches.size()!=1 || inventory.get(0).getRoleValue()!=proof.getRole()) throw invalid();
            var item=matches.get(0);
            if (item.getRevision().getSizeBytes()!=inventory.get(0).getSizeBytes()
                    || !item.getContentSha256().getDigest().equals(inventory.get(0).getSha256())) throw invalid();
            var exact=new ExactReceipt(reference.datasetUri()+"/"+proof.getRelativePath(),ObjectRevisionCodec.decode(item.getRevision()),
                    HexFormat.of().formatHex(item.getContentSha256().getDigest().toByteArray()));
            if (!LanceBlobMemberProofVerifier.requireExact(reference,held.closure().extentPack().root(),proof,exact).equals(item))
                throw invalid();
            live.run();return exact;
        } catch (IOException e) { throw new IllegalStateException("Original immutable observer frame is unavailable",e); }
    }

    private static ByteString hex(String value) { return ByteString.copyFrom(HexFormat.of().parseHex(value)); }
    private static SecurityException invalid() { return new SecurityException("Changed original APPEND witness"); }
}
