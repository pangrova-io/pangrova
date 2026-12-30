package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** No SELECT owner is accepted: the metadata row, immutable intent and physically confirmed owner identify this reader. */
@Internal
public final class GeneratedDatasetReader {
    private GeneratedDatasetReader() {}

    public record Request(SourceCoordinatorActor actor, TrainingDatasetClient.Observed version,
            TrainingDatasetClient.Hold source, String target) {
        public Request {
            Objects.requireNonNull(actor);
            var row=version.row();
            if (version.revision()<=0 || version.retired() || row.control().stage()>=4 || row.intent().isEmpty()
                    || !row.holds().contains(source) || source.iceberg().isEmpty()
                    || row.holds().stream().anyMatch(h->h.phase()!=TrainingDatasetClient.Phase.PINNED)
                    || !source.iceberg().orElseThrow().targets().contains(target)) throw invalid();
        }
        private void key(DataOutputStream out) throws IOException {
            var key=version.row().key();
            for (var part:List.of(key.tenant(),key.catalog(),key.schema(),key.dataset())) text(out,part,1024);
            out.writeLong(key.version());
        }
        private byte[] intent() {return Sha256Digests.sha256().digest(version.row().intent().toByteArray());}
        byte[] prefix() {
            return encode(out->{key(out);text(out,source.source(),1024);text(out,target,1024);
                out.write(source.identity().toByteArray());out.write(intent());});
        }
        ByteString select(int rank) {
            if(rank < -1 || rank>=4096)throw invalid();
            return ByteString.copyFrom(encode(out->{out.writeByte(1);actor.write(out);key(out);
                text(out,version.row().principal(),1024);out.writeLong(version.revision());
                text(out,source.source(),1024);text(out,target,1024);out.write(intent());out.write(source.identity().toByteArray());
                out.writeByte(rank<0?0:1);if(rank>=0)out.writeShort(rank);}));
        }
    }

    public record Held(Request request,GeneratedNativePublication publication) {
        public void verifyManifest(byte[] bytes,org.pangrova.protocol.v2.GeneratedColumnSet columns) throws IOException {
            var ice=request.source().iceberg().orElseThrow();
            publication.verifyLeaf(bytes,ice.table(),ice.snapshot(),request.target(),HexFormat.of().formatHex(ice.declaration().toByteArray()),
                    java.util.Optional.of(columns));
        }
    }
    static Held decode(Request r, GenerationClient.Submission job, ByteString data,long at) throws IOException {
        if (data.isEmpty() || data.size()>64*1024 || at<r.version().revision())throw invalid();
        try(var in=new DataInputStream(data.newInput())) {
            var expected=r.prefix();
            if(!Arrays.equals(expected,in.readNBytes(expected.length)))throw invalid();
            var result=GeneratedNativePublication.read(in,job,at,r.version().row().key().tenant(),r.source().iceberg().orElseThrow().table(),r.target());
            if(result.sourcePublicationRevision()>=r.version().revision())throw invalid();
            return new Held(r,result);
        }
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("Invalid original Dataset generation holder");}
}
