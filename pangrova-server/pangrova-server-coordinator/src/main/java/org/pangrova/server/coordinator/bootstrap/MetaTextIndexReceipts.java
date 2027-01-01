package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import java.time.Instant;
import java.util.*;

/** Produce the public BM25 manifest only from the complete actual DAG. Work shards are not published members. */
final class MetaTextIndexReceipts {
    private MetaTextIndexReceipts(){}
    static GenerationManifest prepare(MetaGenerationJobs.Original original,List<MetaTabularManifest.Completed> reports,Instant at){
        var job=original.job();if(!"TEXT_INDEX".equals(job.artifactType())||!"pangrova.bm25.segment".equals(job.formatId())
                ||!job.jobId().startsWith("index-build:tenant-")||job.expectedPages()!=reports.size()||reports.size()!=original.pages().size())throw invalid();
        var byPage=new HashMap<String,MetaTabularManifest.Completed>();
        for(var r:reports)if(byPage.putIfAbsent(r.lease().pageId(),r)!=null)throw invalid();
        var objects=new HashSet<String>();var uris=new HashSet<String>();var sources=new HashSet<String>();
        var rowCounts=new HashMap<String,Long>();var consumed=new HashSet<String>();var members=new ArrayList<GenerationOutput>();
        long rows=0,bytes=0;int finalCount=0;
        for(var page:original.pages().stream().sorted(Comparator.comparingInt(org.pangrova.generation.api.page.GenerationPage::pageOrdinal)).toList()){
            var accepted=byPage.get(page.pageId());if(accepted==null)throw invalid();var lease=accepted.lease();var report=accepted.receipt();
            if(!job.tenantId().equals(lease.tenantId())||!job.jobId().equals(lease.jobId())||lease.stageId()!=page.stageId()||lease.partitionId()!=page.partitionId()
                    ||lease.pageOrdinal()!=page.pageOrdinal()||lease.kind()!=page.kind()||lease.attemptId()>=page.maxAttempts()
                    ||!lease.splits().equals(page.splits())||!lease.dependencyPageIds().equals(page.dependencyPageIds())||at.isBefore(report.completedAt()))throw invalid();
            var outputs=report.outputs();var positions=new HashSet<Integer>();long expected;
            if(page.kind()==GenerationPageKind.SOURCE_MAP){
                if(page.splits().size()!=1||!page.dependencyPageIds().isEmpty()||outputs.size()!=3||!sources.add(page.splits().get(0).dataObjectId()))throw invalid();
                expected=outputs.get(0).rowCount();rows=Math.addExact(rows,expected);
            }else{
                if(!(page.kind()==GenerationPageKind.DEPENDENCY_REDUCE||page.kind()==GenerationPageKind.GENERATION_FINALIZE)||outputs.size()!=1
                      ||!page.splits().isEmpty()||page.dependencyPageIds().isEmpty()||page.dependencyPageIds().size()>64)throw invalid();
                long total=0;for(var parent:page.dependencyPageIds()){
                    var previous=rowCounts.get(parent);
                    if(previous==null||!consumed.add(parent) || byPage.get(parent).lease().stageId()>=page.stageId())throw invalid();
                    total=Math.addExact(total,previous);
                }expected=total;
                if(page.kind()==GenerationPageKind.GENERATION_FINALIZE){finalCount++;if(expected!=rows||page.pageOrdinal()!=reports.size()-1)throw invalid();}
            }
            for(var o:outputs){
                String role,source;GenerationOutputScope scope;
                if(page.kind()==GenerationPageKind.SOURCE_MAP && (o.ordinal()==0||o.ordinal()==1)){
                    role=o.ordinal()==0?"BM25_POSTINGS":"ROW_LOCATORS";scope=GenerationOutputScope.SOURCE_OBJECT;source=page.splits().get(0).dataObjectId();
                }else if((page.kind()==GenerationPageKind.SOURCE_MAP&&o.ordinal()==2)||(page.kind()==GenerationPageKind.DEPENDENCY_REDUCE&&o.ordinal()==0)){
                    role="BM25_STATS_SHARD";scope=GenerationOutputScope.WORK_UNIT;source=page.pageId();
                }else if(page.kind()==GenerationPageKind.GENERATION_FINALIZE&&o.ordinal()==0) {
                    role="BM25_CORPUS_STATS";scope=GenerationOutputScope.GENERATION;source=job.stagingGeneration();
                }else throw invalid();
                if(!positions.add(o.ordinal())||!objects.add(o.objectId())||!uris.add(o.opaqueUri())
                      ||!role.equals(o.objectRole())||scope!=o.scope()||!source.equals(o.sourceObjectId())||expected!=o.rowCount()
                      ||o.exactRevision().isEmpty()||!o.exactRevision().orElseThrow().matchesLocation(o.opaqueUri(),o.sizeBytes()))throw invalid();
                if(scope!=GenerationOutputScope.WORK_UNIT){bytes=Math.addExact(bytes,o.sizeBytes());members.add(o);}
            }
            rowCounts.put(page.pageId(),expected);
        }
        if(finalCount!=1||consumed.size()!=reports.size()-1||members.size()!=Math.addExact(Math.multiplyExact(sources.size(),2),1))throw invalid();
        return MetaNativeIndexReceipts.manifest(job,members,rows,bytes,at);
    }
    private static IllegalStateException invalid(){return new IllegalStateException("Incomplete original BM25 graph or corpus");}
}
