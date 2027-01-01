package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.LanceBlobReaderSelection;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One dedicated foreground read pin; a Dataset hold, unowned SQL name or request hash is not a grant. */
public final class LanceBlobReaderClient {
    private final Channel channel;
    private final ReadRoute route;
    LanceBlobReaderClient(Channel channel, ReadRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = Objects.requireNonNull(route);
    }

    public record Request(DdlOwner owner, String acceptance, String actor, String tenant, long authorizationRevision,
            String catalog, String incarnation, long catalogRevision, String schema, String table, UUID uuid, long snapshot,int field,int purpose) {
        public Request {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(uuid);
            digestBytes(acceptance);
            if (field<0 || (purpose!=1 && purpose!=2) || authorizationRevision <= 0 || catalogRevision <= 0 || snapshot <= 0
                    || uuid.equals(new UUID(0, 0))) throw new IllegalArgumentException("Invalid original Blob reader identity");
        }

        private void name(DataOutputStream out) throws IOException {
            text(out, tenant, 1024); text(out, catalog, 256); text(out, schema, 256); text(out, table, 256);
        }

        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptance));
                text(out, tenant, 1024);
                text(out, actor, 1024);
                out.writeLong(authorizationRevision);
                name(out);
                text(out, incarnation, 128);
                out.writeLong(catalogRevision);
                out.writeLong(uuid.getMostSignificantBits()); out.writeLong(uuid.getLeastSignificantBits());
                out.writeLong(snapshot);out.writeInt(field);out.writeByte(purpose);
            });
        }

        byte[] operation() {
            return hash(ascii("PANGROVA-META-LANCE-ORIGINAL-BLOB-READER-OP-V17\0"), encode(out -> {
                text(out, owner.anchor().executionId(), 128);
                name(out);
                out.writeLong(snapshot);out.writeInt(field);out.writeByte(purpose);
            }));
        }
    }

    /** Only a confirmed source mutation can issue this selector. */
    public static final class Pin {
        private final Request request;
        private final long revision;
        private final String sha256;
        private Pin(Request original, long revision, ByteString digest) {
            if (revision <= 0 || digest.size() != 32 || digest.equals(ByteString.copyFrom(new byte[32]))) {
                throw new IllegalArgumentException("Invalid original original Blob reader receipt");
            }
            this.request = original;
            this.revision = revision;
            this.sha256 = HexFormat.of().formatHex(digest.toByteArray());
        }
        public Request request() { return request; }
        public long revision() { return revision; }
        public String sha256() { return sha256; }

        @Override public boolean equals(Object other) {
            return other instanceof Pin pin && revision == pin.revision
                    && request.equals(pin.request) && sha256.equals(pin.sha256);
        }

        @Override public int hashCode() { return Objects.hash(request, revision, sha256); }

        LanceBlobReaderSelection.Builder selector() {
            return LanceBlobReaderSelection.newBuilder().setExecutionId(request.owner().anchor().executionId())
                    .setOriginalAcceptanceSha256(ByteString.copyFrom(digestBytes(request.acceptance())))
                    .setPinSha256(ByteString.copyFrom(digestBytes(sha256))).setRetainedVersion(request.snapshot()).setFieldId(request.field());
        }
    }

    public record DatasetGrant(TrainingDatasetClient.Key key,ByteString hold,ByteString lease,String field,boolean preparing) {}
    /** One original control, not a retry token. No second command may replace an unjoined first command. */
    public ByteString issue(RuntimeGrant request,SourcePublicationIntentCodec.StageWorker worker,
            org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,MetaCallDeadline workflow) {
        var r=request.reader;
        if(!r.owner().anchor().executionId().equals(c.execution())||!r.tenant().equals(c.tenant())||!r.actor().equals(c.principal())
            || !r.owner().anchor().ownerId().equals(c.owner().getOwnerId()) || !r.owner().anchor().ownerIncarnation().equals(c.owner().getOwnerIncarnation())
            || r.owner().anchor().fencingToken()!=c.owner().getFencingToken())throw new SecurityException("Not original control owner");
        var nonce=UUID.randomUUID();
        byte[] ticket=encode(out->{out.write(r.body());if(request.pin!=null){out.writeByte(1);out.write(digestBytes(request.pin.sha256()));}
            else{var ds=request.dataset;var k=ds.key();out.writeByte(2);
                for(var v:java.util.List.of(k.tenant(),k.catalog(),k.schema(),k.dataset()))text(out,v,1024);out.writeLong(k.version());
                SourceAuthorityChecks.digest(ds.hold());SourceAuthorityChecks.digest(ds.lease());
                out.write(ds.hold().toByteArray());out.write(ds.lease().toByteArray());text(out,ds.field(),256);out.writeBoolean(ds.preparing());}
            SourcePublicationIntentCodec.writeWorker(out,worker);out.writeLong(c.epoch());out.writeLong(nonce.getMostSignificantBits());
            out.writeLong(nonce.getLeastSignificantBits());out.write(c.commandSha256().toByteArray());out.write(c.scopeSha256().toByteArray());
            out.writeByte(c.operation());out.writeLong(c.deadline().getEpochSecond());out.writeInt(c.deadline().getNano());});
        var fingerprint=ByteString.copyFrom(hash(ascii("PANGROVA-LANCE-ORIGINAL-BLOB-READ-TICKET-V17\0"),ticket));
        var id=operation(fingerprint,0);
        var encoded=SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_BLOB_READ_CONTROL_VALUE,id,
            encode(out->{out.write(ticket);out.writeByte(0);}),c.deadline());
        var m=SourceAuthorityChecks.original(route,id,encoded.intentSha256(),c.deadline()).setLanceBlobReadControl(encoded.envelope()).build();
        var issued=new SourceMutationCall<ByteString>(channel,m,receipt->{
            SourceAuthorityChecks.requireReceipt(m,receipt);
            if(!receipt.hasLanceBlobReadControlSha256()||!receipt.getLanceBlobReadControlSha256().equals(fingerprint))throw new SecurityException("Not original control ticket");
            return fingerprint;},why->{throw new SecurityException("Original read cannot be issued: "+why);},null).mutate(c.deadline(),workflow);
        if(!fingerprint.equals(issued))throw new IllegalStateException("Original read issue unknown");return issued;
    }
    public static final class RuntimeGrant{
        private final Request reader;private final Pin pin;private final DatasetGrant dataset;
        private RuntimeGrant(Request reader,Pin pin,DatasetGrant dataset){this.reader=Objects.requireNonNull(reader);this.pin=pin;this.dataset=dataset;}
        public static RuntimeGrant query(Pin pin){return new RuntimeGrant(pin.request(),pin,null);}
        public static RuntimeGrant dataset(Request request,DatasetGrant lease){return new RuntimeGrant(request,null,Objects.requireNonNull(lease));}
    }
    static ByteString operation(ByteString ticket,int phase){return ByteString.copyFrom(hash(ascii("PANGROVA-LANCE-BLOB-READ-CONTROL-OP-V17\0"),
        encode(out->{out.write(ticket.toByteArray());out.writeByte(phase);})));}
    public Pin acquire(Request original, Instant deadline, MetaCallDeadline workflow) {
        var id = ByteString.copyFrom(original.operation());
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_BLOB_READER_VALUE,
                id, original.body(), deadline);
        var mutation = SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setLanceBlobReader(command.envelope()).build();
        var pin = new SourceMutationCall<Pin>(channel, mutation, receipt -> {
            SourceAuthorityChecks.requireReceipt(mutation, receipt);
            if (!receipt.hasLanceBlobReaderSha256()) throw new IllegalStateException("Missing original Blob read pin receipt");
            return new Pin(original, receipt.getAppliedRevision(), receipt.getLanceBlobReaderSha256());
        }, reason -> { throw new SecurityException("original Blob query reader refused: " + reason); }, null)
                .mutate(deadline, workflow);
        if (pin == null) throw new IllegalStateException("Unconfirmed original Blob query reader acquisition");
        return pin;
    }
}
