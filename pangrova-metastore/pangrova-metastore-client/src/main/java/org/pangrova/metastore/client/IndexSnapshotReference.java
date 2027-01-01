package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.HexFormat;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.*;

/** An SDK-produced candidate for one native Iceberg index reference. Not a write grant or table head. */
@Internal
public record IndexSnapshotReference(boolean attach, UUID operation, UUID tableUuid, String root,
        long claimRevision, long pinRevision, long authorizationRevision, long catalogRevision,
        long headRevision, long snapshot, String previousUri, ObjectRef previous, String targetUri, ObjectTarget target) {
    public static final long MAX_BYTES=64L*1024*1024;
    public IndexSnapshotReference {
        previous.requireLimit(MAX_BYTES); target.requireLimit(MAX_BYTES);
        if(operation.equals(new UUID(0,0)) || tableUuid.equals(new UUID(0,0)) || claimRevision<=0 || pinRevision<=0
                || authorizationRevision<=0 || catalogRevision<=0 || headRevision<=0 || snapshot<=0
                || !previous.revision().matchesLocation(previousUri,previous.revision().sizeBytes())
                || !target.target().matchesUri(URI.create(targetUri)) || !previousUri.startsWith(root+"/metadata/")
                || root.endsWith("/") || previousUri.equals(targetUri) || previous.contentSha256().equals(target.contentSha256())
                || previous.revision().provider()!=target.target().provider() || !previous.revision().scopeSha256().equals(target.target().scopeSha256()))
            throw new IllegalArgumentException("Index reference candidate differs from the selected native metadata");
        String suffix=targetUri.substring(targetUri.startsWith(root+"/metadata/"+operation)?(root+"/metadata/"+operation).length():0);
        if(!java.util.Set.of(".metadata.json",".gz.metadata.json",".metadata.json.gz").contains(suffix))
            throw new IllegalArgumentException("Index reference metadata is not exclusive to this SDK operation");
    }
    void append(DataOutputStream out)throws IOException{
        out.writeBoolean(attach);uuid(out,operation);uuid(out,tableUuid);text(out,root,4096);
        for(long n:new long[]{claimRevision,pinRevision,authorizationRevision,catalogRevision,headRevision,snapshot})out.writeLong(n);
        text(out,previousUri,8192);ImmutableRootRefCodec.writeObject(out,previous);
        text(out,targetUri,8192);out.write(ImmutableRootRefCodec.encodeTarget(target,MAX_BYTES));
    }
    public String sha256(){return HexFormat.of().formatHex(hash(ascii("PANGROVA-ICEBERG-INDEX-REF-DRAFT-V1\u0000"),encode(this::append)));}
    private static void uuid(DataOutputStream out,UUID v)throws IOException{
        out.writeLong(v.getMostSignificantBits());out.writeLong(v.getLeastSignificantBits());
    }
}
