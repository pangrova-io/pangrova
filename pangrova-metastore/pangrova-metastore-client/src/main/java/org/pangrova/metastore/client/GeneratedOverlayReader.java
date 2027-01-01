package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Read authority attached to one admitted foreground SELECT, never to the original publisher or a table alias. */
@Internal
public final class GeneratedOverlayReader {
    private GeneratedOverlayReader() {}

    public record Request(DdlOwner owner, String acceptance, String tenant, String principal, long authorizationRevision,
            String catalog, String schema, String table, String incarnation, long catalogRevision, UUID tableId,
            long snapshot, String definitionsSha256, String target) {
        public Request {
            if (authorizationRevision <= 0 || catalogRevision <= 0 || snapshot <= 0
                    || tableId.equals(new UUID(0, 0))) throw invalid();
            digestBytes(acceptance);
            digestBytes(definitionsSha256);
        }

        byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptance));
                text(out, tenant, 1024); text(out, principal, 1024);
                out.writeLong(authorizationRevision);
                text(out, tenant, 1024); text(out, catalog, 1024); text(out, schema, 1024); text(out, table, 1024);
                text(out, incarnation, 1024); out.writeLong(catalogRevision);
                out.writeLong(tableId.getMostSignificantBits()); out.writeLong(tableId.getLeastSignificantBits());
                out.writeLong(snapshot); out.write(digestBytes(definitionsSha256)); text(out, target, 1024);
            });
        }

        ByteString selection(int rank) {
            if (rank < -1 || rank >= 4096) throw invalid();
            return ByteString.copyFrom(encode(out -> {
                out.writeByte(rank == -1 ? 1 : 2); out.write(body());
                if (rank >= 0) out.writeShort(rank);
            }));
        }
    }

    public record Lookup(DdlOwner owner,String acceptance,String tenant,String principal,long authorizationRevision,
            String artifact,String generation,String manifest) {
        byte[] header() {
            return encode(out->{SourceCatalogIntentCodec.writeOwner(out,owner);out.write(digestBytes(acceptance));
                text(out,tenant,1024);text(out,principal,1024);out.writeLong(authorizationRevision);});
        }
        ByteString selection() {
            return ByteString.copyFrom(encode(out->{out.writeByte(3);out.write(header());text(out,artifact,1024);
                text(out,generation,1024);out.write(digestBytes(manifest));}));
        }
        Request request(ByteString data) throws IOException {
            try (var in=new DataInputStream(data.newInput())) {
                byte[] head=header();
                if (!Arrays.equals(head,in.readNBytes(head.length)) || !word(in,1024).equals(tenant)) throw invalid();
                return new Request(owner,acceptance,tenant,principal,authorizationRevision,word(in,1024),
                        word(in,1024),word(in,1024),word(in,1024),in.readLong(),uuid(in),in.readLong(),hash(in),word(in,1024));
            }
        }
    }

    public record Held(Request request, GenerationClient.Submission original, String writeQuery, String proposal,
            long sourceHead, String sourceMetadata, String owner, GenerationClient.Publication publication,
            long sourcePublicationRevision, ExactObjectRevision manifest, String manifestSha256) {
        /** Match the original immutable provider bytes to the exact INSERT, declaration order and selected leaf. */
        public void verifyManifest(byte[] bytes, GeneratedColumnSet definitions) throws IOException {
            if (definitions == null || !Sha256Digests.sha256Hex(definitions.toByteArray()).equals(request.definitionsSha256())) throw invalid();
            verifyLeaf(bytes,java.util.Optional.of(definitions));
        }

        public void verifyLeaf(byte[] bytes, java.util.Optional<GeneratedColumnSet> expectedDefinitions) throws IOException {
            new GeneratedNativePublication(original,writeQuery,proposal,sourceHead,sourceMetadata,owner,publication,
                    sourcePublicationRevision,manifest,manifestSha256).verifyLeaf(bytes,request.tableId(),request.snapshot(),request.target(),
                            request.definitionsSha256(),expectedDefinitions);
        }
    }

    static Held decode(Request request, GenerationClient.Submission job, ByteString bytes, long at) throws IOException {
        if (bytes.isEmpty() || bytes.size()>64*1024) throw invalid();
        try (var in = new DataInputStream(bytes.newInput())) {
            byte[] expected = request.body();
            if (!Arrays.equals(expected,in.readNBytes(expected.length))) throw invalid();
            var p=GeneratedNativePublication.read(in,job,at,request.tenant(),request.tableId(),request.target());
            return new Held(request,p.original(),p.writeQuery(),p.proposal(),p.sourceHead(),p.sourceMetadata(),p.owner(),p.publication(),
                    p.sourcePublicationRevision(),p.manifest(),p.manifestSha256());
        }
    }

    private static UUID uuid(DataInputStream in) throws IOException { return new UUID(in.readLong(),in.readLong()); }
    private static String hash(DataInputStream in) throws IOException {
        byte[] raw=in.readNBytes(32);
        if (raw.length!=32 || Arrays.equals(raw,new byte[32])) throw invalid();
        return HexFormat.of().formatHex(raw);
    }
    private static String word(DataInputStream in,int bound) throws IOException {
        int size=in.readUnsignedShort();
        if (size<=0 || size>bound) throw invalid();
        byte[] raw=in.readNBytes(size); String value=new String(raw,StandardCharsets.UTF_8);
        if (raw.length!=size || !Arrays.equals(value.getBytes(StandardCharsets.UTF_8),raw) || value.isBlank()
                || value.codePoints().anyMatch(Character::isISOControl)) throw invalid();
        return value;
    }
    private static IllegalArgumentException invalid() {return new IllegalArgumentException("Invalid original generated SELECT publication");}
}
