package org.pangrova.testing.integration.e2e.speculation;

import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.ManagedBlobConfirmationFixture;

import static org.assertj.core.api.Assertions.assertThat;

/** Cross-check independent Meta Raft evidence against both actual workers and every original member. */
record OriginalBlobStageWitness(ManagedBlobConfirmationFixture.Original captured, ProcessMetaAuthority.RetainedBlob kept,
        LanceBlobCandidateObserveResult result, LanceBlobExtentRoot root,List<LanceReadObjectReceipt> members) {
    static OriginalBlobStageWitness read(Path directory, IndependentLocalProcesses processes, String catalog,
            String table, String execution, String fingerprint, long version) throws Exception {
        var a=processes.stageAuthority();
        var cut=a.meta().originalBlobStage(a.coordinator(),catalog,"default",table,version,execution,fingerprint);
        var kept=a.meta().retainedBlob(a.coordinator(),catalog,"default",table,version);
        assertThat(kept.acceptance()).isEqualTo(cut.acceptance());
        var event=ManagedBlobConfirmationFixture.read(directory,execution,fingerprint,version);
        var retired=event.originalRetirement();
        var inventory=event.originalInventory();
        var reply=event.originalResult();
        assertThat(retired.getState()).isEqualTo(org.pangrova.protocol.v2.LanceBlobStageControlResult.State.RETIRED);
        assertThat(retired.getInvocationId()).isEqualTo(event.producerInvocation());
        assertThat(hex(retired.getRequestSha256())).isEqualTo(cut.stageRequest());
        assertThat(Sha256Digests.sha256Hex(retired.toByteArray())).isEqualTo(cut.retirement());
        assertThat(Sha256Digests.sha256Hex(reply.toByteArray())).isEqualTo(cut.candidateObservation());
        assertThat(reply.getSdkJoined()).isTrue();
        assertThat(reply.getOriginalObserver().getInvocationId()).isEqualTo(event.observerInvocation()).isNotEqualTo(event.producerInvocation());
        assertThat(hex(reply.getOriginalObserver().getRequestSha256())).isEqualTo(event.observerRequest());
        assertThat(hex(reply.getSelectionSha256())).isEqualTo(event.selectionSha());
        assertThat(reply.getInventorySha256()).isEqualTo(inventory.getInventorySha256());
        assertThat(reply.getOriginalObserver().getTargetWorker()).isEqualTo(WorkerExecutionIdentity.parseFrom(event.observer()))
                .isNotEqualTo(WorkerExecutionIdentity.parseFrom(event.producer()));
        assertThat(event.producerEndpoint()).isNotEqualTo(event.observerEndpoint());
        assertThat(reply.getFieldRowsCount()).isOne();
        assertThat(reply.getFieldRows(0).hasFieldId()).isTrue();
        assertThat(reply.getFieldRows(0).getFieldId()).isEqualTo(cut.acceptance().fieldId());
        assertThat(reply.getFieldRows(0).getRowsSha256()).isEqualTo(com.google.protobuf.ByteString.EMPTY);
        assertThat(reply.getFieldRows(0).getExtentRoot()).isEqualTo(inventory.getProducerExtentRoot());
        var root=inventory.getProducerExtentRoot();
        assertThat(root.getFormatVersion()).isOne();
        assertThat(root.getVersion()).isEqualTo(version);
        assertThat(root.getRows()).isEqualTo(reply.getRows()).isEqualTo(cut.acceptance().rows());
        assertThat(hex(root.getPublicationIntentSha256())).isEqualTo(fingerprint);
        assertThat(hex(root.getPackSha256())).isEqualTo(kept.pack().sha256());
        assertThat(hex(root.getPackIndexSha256())).isEqualTo(kept.indexSha256());
        assertThat(root.getPackIndexBytes()).isEqualTo(kept.indexBytes());
        assertThat(hex(root.getParentPackSha256())).isEqualTo(kept.parentPack());
        assertThat(event.genesis()).isEqualTo(version==1);
        assertThat(event.parentFingerprint()).isEqualTo(kept.parentFingerprint());
        var actual=event.originals();
        assertThat(actual).hasSize(inventory.getMembersCount());
        var byPath=actual.stream().collect(java.util.stream.Collectors.toMap(LanceReadObjectReceipt::getRelativePath,x->x));
        for(var m:inventory.getMembersList()) {
            var receipt=byPath.get(m.getRelativePath());
            assertThat(receipt).isNotNull();
            var r=org.pangrova.protocol.storage.ObjectRevisionCodec.decode(receipt.getRevision());
            assertThat(r.scopeSha256()).isEqualTo(kept.pack().revision().scopeSha256());
            assertThat(r.sizeBytes()).isEqualTo(m.getSizeBytes());
            assertThat(receipt.getContentSha256().getDigest()).isEqualTo(m.getSha256());
            if(m.getRole()==LanceBlobStageInventory.Member.Role.MANIFEST) {
                assertThat(r).isEqualTo(cut.acceptance().manifest().revision());
                assertThat(hex(m.getSha256())).isEqualTo(cut.acceptance().manifest().sha256());
            } else if(m.getRole()==LanceBlobStageInventory.Member.Role.EXTENT_PACK) {
                assertThat(r).isEqualTo(kept.pack().revision());
            }
        }
        var added=inventory.getMembersList().stream().filter(m->m.getRole()==LanceBlobStageInventory.Member.Role.DATA
                || m.getRole()==LanceBlobStageInventory.Member.Role.MEDIA).toList();
        assertThat(added.size()).isBetween(1,256);
        assertThat(inventory.getMembersCount()).isEqualTo(added.size()+3);
        if (event.genesis()) {
            assertThat(root.getDataObjects()).isEqualTo(added.size());
            assertThat(root.getDataBytes()).isEqualTo(added.stream().mapToLong(LanceBlobStageInventory.Member::getSizeBytes).sum());
        }
        return new OriginalBlobStageWitness(event,kept,reply,root,actual);
    }

    org.pangrova.common.file.ExactObjectRevision media(byte[] expected) {
        var matches=members.stream().filter(m->m.getRelativePath().startsWith("_blobs/")
                && m.getRevision().getSizeBytes()==expected.length
                && m.getContentSha256().getDigest().equals(com.google.protobuf.ByteString.copyFrom(org.pangrova.common.crypto.Sha256Digests.sha256().digest(expected)))).toList();
        assertThat(matches).hasSize(1);
        return org.pangrova.protocol.storage.ObjectRevisionCodec.decode(matches.get(0).getRevision());
    }
    static String hex(com.google.protobuf.ByteString value) {return HexFormat.of().formatHex(value.toByteArray());}
}
