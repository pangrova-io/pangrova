package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** A task can read its own postings and locators plus the single independently completed global
 * corpus. A shard from a map/reduction, a current-key lookup or another split never qualifies. */
public final class NativeTextTaskEvidence {
    private NativeTextTaskEvidence(){}
    private static final byte[] PREFIX={(byte)255,'I','T','X'};
    public record Selected(UUID index,int generation,ByteString plan,ByteString split,ByteString source,ByteString outputs,
                           ByteString manifest,ByteString query,ByteString corpus){}
    public static boolean candidate(TaskRequest t){return t.getOperatorBindingsList().stream().anyMatch(b->b.getCapability().equals(BuiltInCapabilityCatalog.bm25RetrievalPlanRef()));}
    public static ArtifactBinding artifact(TaskRequest t){
        var bs=t.getOperatorBindingsList().stream().filter(b->b.getCapability().equals(BuiltInCapabilityCatalog.bm25RetrievalPlanRef())).toList();
        if(bs.size()!=1||bs.get(0).getArtifactsCount()!=1)throw invalid();return bs.get(0).getArtifacts(0);
    }
    public static Selected inspect(TaskRequest t,String column){
        CanonicalTaskRequests.validateForAdmission(t);
        if(t.getTaskKind()!=TaskKind.TASK_KIND_READ||t.getExecutionOptions().hasWrite()||t.getSplitsCount()!=1||t.getExchangeInputsCount()!=0
            ||t.hasWorkerLocalCopyInput()||t.getWorkerLocalStorageBindingsCount()!=0||t.getSubstraitPlan().isEmpty())throw invalid();
        var a=artifact(t);var s=t.getSplits(0);
        if(!a.hasOriginalIndexStorage()||a.hasOriginalGeneratedValuesStorage()||!a.getArtifactType().equals("TEXT_INDEX")
            ||!s.hasIcebergExactTableRoot()||s.getDataObjectId().isBlank()||s.getStartOffset()!=0||s.getLength()!=ExactSourceReadContract.require(s).sizeBytes()
            ||s.getFileDetail().getIndexEvalHintsCount()!=0||!s.getSourceId().equals(a.getSourceId())||!s.getSourceSnapshot().equals(a.getSourceSnapshot())
            ||s.getCatalog().equals(a.getOriginalIndexStorage().getCatalog())||ArtifactStorageAuthorityContract.qualifiedVersionProvider(a.getOriginalIndexStorage()).isEmpty()
            ||a.getSplitObjectsCount()!=3||a.getManifestChecksum().getAlgorithm()!=Checksum.Algorithm.ALGORITHM_SHA256||a.getManifestChecksum().getDigest().size()!=32)throw invalid();
        PublishedGenerationBindingChecksum.verify(a);var id=UUID.fromString(a.getArtifactId());int g=Integer.parseInt(a.getGeneration());
        if(id.equals(new UUID(0,0))||!id.toString().equals(a.getArtifactId())||g<0||!Integer.toString(g).equals(a.getGeneration()))throw invalid();
        var uris=new HashSet<String>();var ids=new HashSet<String>();
        for(var o:a.getSplitObjectsList())if(!uris.add(o.getOpaqueUri())||!ids.add(o.getObjectId())
            ||ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(a.getOriginalIndexStorage(),o).isEmpty())throw invalid();
        var pub=a.getSplitObjectsList().stream().filter(o->o.getScope()==ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_GENERATION).toList();
        var map=a.getSplitObjectsList().stream().filter(o->o.getScope()==ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).toList();
        if(pub.size()!=1)throw invalid();return new Selected(id,g,sha(t.getSubstraitPlan()),sha(s.toByteString()),sha(ByteString.copyFromUtf8(s.getDataObjectId())),
            map(s.getDataObjectId(),map),a.getManifestChecksum().getDigest(),NativeTextTaskPlan.shape(t,column),corpus(g,pub));
    }
    public static ByteString map(String source,List<ArtifactObject> os){
        var rows=os.stream().sorted(Comparator.comparingInt(ArtifactObject::getOrdinal)).toList();
        if(rows.size()!=2||rows.get(0).getRowCount()!=rows.get(1).getRowCount())throw invalid();
        var md=Sha256Digests.sha256();md.update("PANGROVA-TEXT-SOURCE-OUTPUTS-V1\0".getBytes(StandardCharsets.US_ASCII));
        for(int i=0;i<2;i++){var o=rows.get(i);if(!real(o)||o.getScope()!=ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT||o.getOrdinal()!=i
                ||!o.getObjectRole().equals(i==0?"BM25_POSTINGS":"ROW_LOCATORS")||!source.equals(o.getSourceObjectId()))throw invalid();
            var raw=o.toByteArray();md.update(ByteBuffer.allocate(4).putInt(raw.length).array());md.update(raw);}
        return ByteString.copyFrom(md.digest());
    }
    public static ByteString corpus(int generation,List<ArtifactObject> os){
        if(os.size()!=1)throw invalid();var o=os.get(0);
        if(!real(o)||o.getOrdinal()!=0||o.getScope()!=ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_GENERATION||!o.getObjectRole().equals("BM25_CORPUS_STATS")
            ||!Integer.toString(generation).equals(o.getSourceObjectId()))throw invalid();return sha(o.toByteString());
    }
    private static boolean real(ArtifactObject o){return !o.getObjectId().isBlank()&&!o.getOpaqueUri().isBlank()&&o.getSizeBytes()>0&&o.hasExactRevision()
        &&o.getChecksum().getAlgorithm()==Checksum.Algorithm.ALGORITHM_SHA256&&o.getChecksum().getDigest().size()==32&&o.getUnknownFields().asMap().isEmpty();}
    public static ByteString select(TaskRequest t,String column,ByteString hold,int map,int last){if(hold.isEmpty())throw invalid();
        return body(inspect(t,column),column,sha(hold),map,last);}
    private static ByteString body(Selected a,String column,ByteString hold,int map,int last){
        if(map<0||last<=map||last>=4096||hold.size()!=32||hold.equals(ByteString.copyFrom(new byte[32]))||!column.matches("[a-zA-Z_][a-zA-Z_0-9]{0,127}"))throw invalid();
        var text=column.getBytes(StandardCharsets.US_ASCII);
        var b=ByteBuffer.allocate(288+text.length).put(PREFIX).putLong(a.index().getMostSignificantBits()).putLong(a.index().getLeastSignificantBits()).putInt(a.generation());
        for(var d:List.of(a.plan(),a.split(),a.source(),a.outputs(),a.manifest(),a.query(),hold))b.put(d.toByteArray());
        b.putShort((short)map).putShort((short)last).put(a.corpus().toByteArray()).putInt(text.length).put(text);
        return ByteString.copyFrom(b.array());
    }
    public static TaskAdmissionSealRequest require(TaskRequest t,ByteString approval){
        if(approval==null||approval.size()<=288)throw invalid();var b=approval.asReadOnlyByteBuffer();b.position(216);
        var hold=new byte[32];b.get(hold);int rank=Short.toUnsignedInt(b.getShort()),last=Short.toUnsignedInt(b.getShort());b.position(284);
        int len=b.getInt();if(len<1||len>128||b.remaining()<=len)throw invalid();
        byte[] utf=new byte[len];b.get(utf);String column=new String(utf,StandardCharsets.US_ASCII);
        if(!approval.startsWith(body(inspect(t,column),column,ByteString.copyFrom(hold),rank,last)))throw invalid();
        return CanonicalTaskAdmissionSeals.create(t);
    }
    private static ByteString sha(ByteString v){return ByteString.copyFrom(Sha256Digests.sha256().digest(v.toByteArray()));}
    static IllegalArgumentException invalid(){return new IllegalArgumentException("Expected the exact held Native text source, corpus and reader task");}
}
