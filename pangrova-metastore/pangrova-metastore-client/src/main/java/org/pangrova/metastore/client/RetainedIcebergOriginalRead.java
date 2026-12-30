// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.meta.v1.ManagedIcebergRetainedOriginal;
import org.pangrova.protocol.meta.v1.ManagedIcebergRetainedOriginalQuery;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** An authenticated catalog projection, not an external-storage credential or arbitrary object grant. */
public record RetainedIcebergOriginalRead(String tableRoot,String metadataUri,ExactObjectRevision metadata,String metadataSha256,
        long snapshot,long sequence,String sourcePolicySha256,Optional<IcebergNativeMembershipEvidence> nativeEvidence,Instant expiresAt,ManagedIcebergRetainedOriginal projection){
    public static ManagedIcebergRetainedOriginalQuery selection(String namespace,String table,UUID uuid,String inc,long catalog,long head,long snap,long acl){
        if(uuid.equals(new UUID(0,0))||namespace.isBlank()||table.isBlank()||inc.isBlank()||catalog<=0||acl<=0
                ||!(head==1&&snap== -1 || head>=2&&snap>0))throw new IllegalArgumentException("Expected exact retained table and source revision");
        var id=ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array();
        return ManagedIcebergRetainedOriginalQuery.newBuilder().setNamespace(namespace).setTable(table).setTableUuid(ByteString.copyFrom(id))
                .setCatalogIncarnation(inc).setCatalogRevision(catalog).setExpectedHeadRevision(head).setExpectedSnapshot(snap).setAuthorizationRevision(acl).build();
    }
    /** Pure decoding against an already authorized exact source; this method does not issue any permission. */
    public static RetainedIcebergOriginalRead decode(ByteString scope,ManagedIcebergRetainedOriginalQuery q,ManagedIcebergRetainedOriginal v,Instant expires){
        var t=v.getRetained();long snap=q.getExpectedSnapshot();boolean nativeHead=snap>0;
        if(!v.hasSelection()||!q.equals(v.getSelection())||!v.hasRetained()||!t.getNamespace().equals(q.getNamespace())
                ||!t.getTable().equals(q.getTable())||!t.getTableUuid().equals(q.getTableUuid())||t.getHeadRevision()!=q.getExpectedHeadRevision()
                ||t.getFormatVersion()!=2||v.hasNativeMembershipEvidence()!=nativeHead||v.hasMembershipSha256()!=nativeHead
                ||v.hasStableTableSha256()!=nativeHead||v.hasAcceptedFingerprint()!=nativeHead
                ||(nativeHead?(v.getSequence()<=0||v.getSequence()!=q.getExpectedHeadRevision()-1||!t.hasPreviousMetadataLocation()):
                        (v.getSequence()!=0||t.hasPreviousMetadataLocation()))) throw invalid("Wrong retained Iceberg revision");
        try{
            var obj=ImmutableRootRefCodec.decodeObject(v.getCanonicalMetadataRef().toByteArray(),Long.MAX_VALUE);
            if(!obj.revision().matchesLocation(t.getMetadataLocation(),obj.revision().sizeBytes())
                    ||!t.getMetadataLocation().startsWith(t.getLocation()+"/metadata/"))throw invalid("Wrong retained Iceberg metadata identity");
            Optional<IcebergNativeMembershipEvidence> evidence=Optional.empty();
            if(nativeHead){
                var nativeProof=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(v.getNativeMembershipEvidence(),v.getMembershipSha256(),
                        scope,t.getLocation(),obj.revision(),snap);
                var header=nativeProof.original(v.getSequence()).header();
                if(!hash(v.getAcceptedFingerprint()).equals(header.fingerprint())||!hash(v.getStableTableSha256()).equals(header.stableTableSha256()))
                    throw invalid("Foreign retained native Iceberg publication");
                evidence=Optional.of(nativeProof);
            }
            return new RetainedIcebergOriginalRead(t.getLocation(),t.getMetadataLocation(),obj.revision(),obj.contentSha256(),snap,
                    v.getSequence(),hash(v.getSourcePolicySha256()),evidence,expires,v);
        } catch(IOException|IllegalArgumentException e){throw invalid("Malformed original Iceberg receipt");}
    }
    private static String hash(ByteString b){
        if(b.size()!=32||b.equals(ByteString.copyFrom(new byte[32])))throw invalid("Missing original digest");
        return HexFormat.of().formatHex(b.toByteArray());
    }
}
