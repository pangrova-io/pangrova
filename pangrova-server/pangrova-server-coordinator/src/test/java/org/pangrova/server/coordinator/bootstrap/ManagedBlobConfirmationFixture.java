package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.metastore.client.LanceDeclarationClient.BlobAcceptance;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

/** Bounded fixture-only export. Never serializes the request, catalog configuration, input payload or credentials. */
public final class ManagedBlobConfirmationFixture {
    private static final int MAX_REPORT = 2 * 1024 * 1024;
    public record Original(String query, String fingerprint, long version, String producerEndpoint, byte[] producer,
            String observerEndpoint, byte[] observer, String producerInvocation, String observerInvocation,
            String observerRequest, String selectionSha, byte[] retirement, byte[] result, byte[] inventory,
            List<byte[]> members, boolean genesis, String parentFingerprint) {
        public LanceBlobStageInventory originalInventory() throws IOException {
            return LanceBlobStageInventory.parseFrom(inventory);
        }
        public LanceBlobCandidateObserveResult originalResult() throws IOException {
            return LanceBlobCandidateObserveResult.parseFrom(result);
        }
        public LanceBlobStageControlResult originalRetirement() throws IOException {
            return LanceBlobStageControlResult.parseFrom(retirement);
        }
        public List<LanceReadObjectReceipt> originals() throws IOException {
            var values=new java.util.ArrayList<LanceReadObjectReceipt>();
            for(var member:members) values.add(LanceReadObjectReceipt.parseFrom(member));
            return List.copyOf(values);
        }
    }

    private ManagedBlobConfirmationFixture() {}

    static void persist(Path directory, String query, BlobAcceptance accepted,
            OriginalBlobConfirmationObservation.Confirmed cut) throws IOException {
        if (!query.equals(accepted.queryId()) || !accepted.commitFingerprint().equals(cut.fingerprint()))
            throw new IOException("Original SQL acceptance differs from confirmed native stage");
        var s=cut.selection();
        if (!s.hasExtentPack() || !s.hasManifest() || !s.hasTransaction() || s.hasSegmentManifest()
                || s.hasCreateReservation()==s.hasAppendBase() || !s.hasInventory()
                || s.getDataAndMediaCount()<=0 || s.getDataAndMediaCount()>256
                || !cut.selectionSha().equals(Sha256Digests.sha256Hex(s.toByteArray()))
                || !cut.selectionSha().equals(HexFormat.of().formatHex(cut.response().getSelectionSha256().toByteArray())))
            throw new IOException("Not the bounded, joined original extent selection");
        var members=new java.util.ArrayList<byte[]>();
        members.add(s.getManifest().toByteArray());
        members.add(s.getTransaction().toByteArray());
        for(var row:s.getDataAndMediaList())members.add(row.toByteArray());
        members.add(s.getExtentPack().toByteArray());
        var original=new Original(query,cut.fingerprint(),accepted.version(),cut.producerEndpoint(),cut.producer().toByteArray(),
                cut.observerEndpoint(),cut.observer().toByteArray(),cut.producerInvocation(),cut.observerInvocation(),
                cut.observerRequest(),cut.selectionSha(),cut.retired().toByteArray(),cut.response().toByteArray(),
                s.getInventory().toByteArray(),List.copyOf(members),s.hasCreateReservation(),
                s.hasAppendBase()?s.getAppendBase().getSnapshot().getMembershipId():"");
        byte[] bytes=JsonMapperFactory.shared().writeValueAsBytes(original);
        if (bytes.length>MAX_REPORT) throw new IOException("Original qualification receipt is too large");
        var out=path(directory,query);
        var tmp=Files.createTempFile(directory,"original-confirmation-",".staging");
        Files.write(tmp,bytes);
        Files.move(tmp,out,StandardCopyOption.ATOMIC_MOVE);
    }

    private static Path path(Path directory,String query) {
        if (!UUID.fromString(query).toString().equals(query))throw new IllegalArgumentException("Invalid original query id");
        return directory.resolve("confirmed-"+query+".json");
    }
    public static Original read(Path directory,String query,String fingerprint,long version) throws IOException {
        var p=path(directory,query);
        if(Files.size(p)>MAX_REPORT)throw new IOException("Oversized original qualification receipt");
        var r=JsonMapperFactory.shared().readValue(p.toFile(),Original.class);
        if(!r.query().equals(query)||!r.fingerprint().equals(fingerprint)||r.version()!=version)throw new IOException("Foreign original");
        return r;
    }
}
