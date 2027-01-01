package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.*;
import org.pangrova.protocol.catalog.NativeTextTaskEvidence;
import org.pangrova.protocol.v2.*;
import org.pangrova.query.api.journal.QueryStateEvent;
import java.io.*;
import java.util.HexFormat;

/** A coordinator may attest only its actual issued SELECT and frozen Native map/finalizer pair.
 * Its return value cannot authorize another connector, index generation, producer, or object. */
final class MetaNativeTextApproval {
    private MetaNativeTextApproval(){}
    static ByteString select(MetaNativeAnnStage.Evidence e,TaskRequest task,QueryStateEvent event,String acceptance){
        var stage=e.stage();var split=task.getSplits(0);var artifact=NativeTextTaskEvidence.artifact(task);
        if(!event.sql().equals(stage.sql())||!e.issued(split))throw invalid();
        var rows=stage.declarations().stream().filter(r->r.definition().type()==2&&r.id().toString().equals(artifact.getArtifactId())
            &&Integer.toString(r.generation()).equals(artifact.getGeneration())&&r.definition().columns().size()==1).toList();
        if(rows.size()!=1)throw invalid();var row=rows.get(0);var column=row.definition().columns().get(0);
        var selected=NativeTextTaskEvidence.inspect(task,column);if(!HexFormat.of().formatHex(selected.plan().toByteArray()).equals(e.planSha256()))throw invalid();
        var t=stage.target();var access=stage.catalogs().read(t.tenant(),t.principal());var r=access.runtime();var end=access.deadline();var wf=access.workflow();
        if(t.authorizationRevision()!=access.revision())throw invalid();
        var scope=new IndexAuthorityClient.Scope(t.tenant(),t.principal(),access.revision(),t.catalog(),t.incarnation(),t.catalogRevision(),t.schema(),t.table());
        var owner=MetaQueryOwner.from(r).requireOwner(r.currentReadOwner(event.queryId(),end,wf),event.queryId(),end);
        var request=new NativeIndexReader.Request(owner,acceptance,scope,stage.input().uuid(),new IndexAuthorityClient.Generation(row.id(),row.generation()),
                stage.input().snapshot(),stage.input().signedRosterSha256().orElseThrow(),column,event.sql(),true);
        try{var jobs=r.generationJobs();var h=jobs.heldNativeIndex(request,end,wf);
            if(!h.publication().manifest().equals(HexFormat.of().formatHex(selected.manifest().toByteArray())))throw invalid();
            var original=MetaGenerationJobs.restore(h.original());var graph=GenerationClient.Work.firstStage(h.original());int n=graph.size();
            if(n<2||n!=original.pages().size())throw invalid();String src=split.getDataObjectId();
            var maps=original.pages().stream().filter(p->p.kind()==org.pangrova.generation.api.enums.GenerationPageKind.SOURCE_MAP
                &&p.splits().size()==1&&p.splits().get(0).dataObjectId().equals(src)).toList();
            if(maps.size()!=1)throw invalid();int rank=maps.get(0).pageOrdinal(),last=n-1;
            if(rank>=last||rank<0||!graph.get(rank).id().equals(maps.get(0).pageId())
                ||original.pages().stream().noneMatch(p->p.pageOrdinal()==last&&p.pageId().equals(graph.get(last).id())
                    &&p.kind()==org.pangrova.generation.api.enums.GenerationPageKind.GENERATION_FINALIZE))throw invalid();
            var map=report(jobs.nativeIndexReceipt(h,rank,end,wf),h,graph.get(rank).id(),split);
            var fin=report(jobs.nativeIndexReceipt(h,last,end,wf),h,graph.get(last).id(),split);
            var members=map.getOutputsList().stream().filter(o->o.getScope()==ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).toList();
            if(!NativeTextTaskEvidence.map(src,members).equals(selected.outputs())||!NativeTextTaskEvidence.corpus(row.generation(),fin.getOutputsList()).equals(selected.corpus()))throw invalid();
            access.requireLive();return NativeTextTaskEvidence.select(task,column,h.originalHolding(),rank,last);
        }catch(IOException bad){throw new UncheckedIOException(bad);}
    }
    private static ArtifactWorkReport report(GenerationClient.Completion c,NativeIndexReader.Held held,String page,DataSplit split)throws IOException{
        var t=TaskReport.parseFrom(c.report());var w=t.getArtifactWork();
        if(!w.getJobId().equals(held.original().executionId())||!w.getStagingGeneration().equals(held.original().generation())||!w.getPageId().equals(page)
            ||!w.getSourceId().equals(split.getSourceId())||!w.getSourceSnapshot().equals(split.getSourceSnapshot()))throw invalid();return w;
    }
    private static SecurityException invalid(){return new SecurityException("Native text read changed the original query, map, corpus, or held physical source");}
}
