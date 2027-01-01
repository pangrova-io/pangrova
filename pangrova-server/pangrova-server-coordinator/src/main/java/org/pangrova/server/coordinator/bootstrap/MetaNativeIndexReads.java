package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.LiveRead;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.NativeIndexWindow;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.NativeIndexReader;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.planner.analysis.SplitSourceDescriptor;

/** Original SQL planning, retained finite index publication and exact registered Reader.
 * The Reader's key never authenticates a Generation writer, nor can it read any arbitrary job.
 */
final class MetaNativeIndexReads implements QueryDispatcher.PhysicalIndexLookup, PublishedGenerationBindingResolver.ForegroundNativeIndexReads {
    private final CoordinatorMetaCatalogAuthority authority;
    private final Supplier<MetaQueryJournalPublisher> journal;
    private final Function<String,String> originalSql;
    private final CoordinatorNativeIndexReadDeployment reader;
    MetaNativeIndexReads(CoordinatorMetaCatalogAuthority authority,Supplier<MetaQueryJournalPublisher> journal,
            Function<String,String> originalSql,CoordinatorNativeIndexReadDeployment reader){
        this.authority=java.util.Objects.requireNonNull(authority);this.journal=java.util.Objects.requireNonNull(journal);
        this.originalSql=java.util.Objects.requireNonNull(originalSql);this.reader=java.util.Objects.requireNonNull(reader);
    }
    private record Bound(CoordinatorMetaCatalogAuthority.Access access,IndexAuthorityClient.Directory directory,
            IcebergInputReader.Input input,org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner owner,
            String acceptance,String sql){}
    private Optional<Bound> bind(String query,String tenant,String principal,String source,Optional<LiveRead> expected)throws IOException{
        if(!reader.geometry().tenant().equals(tenant))return Optional.empty();
        String sql=originalSql.apply(query); if(sql==null||sql.length()>16384)return Optional.empty();
        var names=source.split("\\.",-1);if(names.length!=3)return Optional.empty();
        var a=authority.read(tenant,principal);var active=a.runtime();var e=a.deadline();var wf=a.workflow();
        var actual=active.currentReadOwner(query,e,wf);
        if(expected.isPresent() && !GenerationExecutionOwner.from(actual).equals(GenerationExecutionOwner.from(expected.orElseThrow().anchor())))throw denied();
        var owner=MetaQueryOwner.from(active).requireOwner(actual,query,e);
        var acceptance=journal.get().foregroundReadOwner(new SourceIssuerIntentCodec.Owner(tenant,principal),owner,e,wf);
        var catalog=a.catalog(names[0]).orElseThrow(MetaNativeIndexReads::denied);
        var scope=new IndexAuthorityClient.Scope(tenant,principal,a.revision(),names[0],catalog.incarnationId(),catalog.revision(),names[1],names[2]);
        if(!(active.indexAuthority().read(scope,e,wf) instanceof IndexAuthorityClient.Directory directory))throw denied();
        if(directory.rows().stream().noneMatch(r->r.definition().type()==11||r.definition().type()==2))return Optional.empty();
        var target=new IcebergInputReader.Target(tenant,principal,a.revision(),names[0],catalog.incarnationId(),catalog.revision(),names[1],names[2]);
        if(!(active.managedIcebergCatalogAuthority().inputs().read(target,Optional.of(directory.tableUuid()),Optional.empty(),Optional.empty(),e,wf)
                instanceof IcebergInputReader.Input input))throw denied();
        if(input.rowFilter().isPresent()||input.signedRosterSha256().isEmpty()||input.membershipSha256().isPresent()||input.columns().isEmpty()
                ||input.columns().stream().anyMatch(c->!c.readable()||c.requiresMask()))return Optional.empty();
        a.requireLive();return Optional.of(new Bound(a,directory,input,owner,acceptance,sql));
    }
    /** Local shape filter only. Meta independently verifies the complete raw request fingerprint and original physical source. */
    static boolean supported(String sql,String fqn,String column){
        if (!column.matches("[a-zA-Z_][a-zA-Z_0-9]{0,127}"))return false;
        String id="[a-zA-Z_][a-zA-Z_0-9]{0,127}", c=Pattern.quote(column);
        var m=Pattern.compile("(?i)\\A\\s*SELECT\\s+"+id+"\\s*,\\s*(?<e>(?:L2_DISTANCE|COSINE_DISTANCE)\\s*\\(\\s*"+c+
                "\\s*,\\s*ARRAY\\s*\\[(?<v>[0-9eE.,+\\-\\s]{1,15000})\\]\\s*\\))\\s+AS\\s+"+id+"\\s+FROM\\s+"+Pattern.quote(fqn)+
                "\\s+ORDER\\s+BY\\s+\\k<e>(?:\\s+ASC)?\\s+LIMIT\\s+(?<k>[1-9][0-9]{0,3})\\s*\\z").matcher(sql);
        if(!m.matches()||Integer.parseInt(m.group("k"))>4096)return false;
        var numbers=m.group("v").split(",",-1);if(numbers.length>2048)return false;
        try {for(String n:numbers)if(n.trim().length()>32||!Float.isFinite(Float.parseFloat(n.trim())))return false;}catch(NumberFormatException invalid){return false;}
        return true;
    }
    static boolean fits(int type,String sql,String fqn,String column){
        return type==11?supported(sql,fqn,column):type==2&&MetaNativeTextQuery.accepts(sql,fqn,column);
    }
    private static IndexDescriptor descriptor(Bound b, IndexAuthorityClient.Row row,boolean ready){
        var scope=b.directory().scope();var d=row.definition();String snapshot=Long.toString(d.snapshot().snapshotId());
        return new IndexDescriptor(row.id().toString(),d.name(),scope.catalog(),scope.schema(),scope.table(),d.columns(),
                IndexType.fromStableId(d.type()),d.properties(),ready?IndexState.READY:IndexState.BUILDING,null,row.generation(),snapshot,
                ready?snapshot:null,row.created(),row.updated(),scope.tenant());
    }
    private Optional<NativeIndexWindow> verify(Bound b,IndexAuthorityClient.Row row,boolean acquire) throws IOException {
        var s=b.directory().scope();var a=b.access();var d=row.definition();
        if(d.columns().size()!=1||!d.snapshot().equals(b.input().snapshot())
                ||!fits(d.type(),b.sql(),String.join(".",s.catalog(),s.schema(),s.table()),d.columns().get(0)))return Optional.empty();
        var request=new NativeIndexReader.Request(b.owner(),b.acceptance(),s,b.directory().tableUuid(),new IndexAuthorityClient.Generation(row.id(),row.generation()),
                d.snapshot(),b.input().signedRosterSha256().orElseThrow(),d.columns().get(0),b.sql(),d.type()==2);
        var jobs=a.runtime().generationJobs();var end=a.deadline();var wf=a.workflow();
        if(!jobs.nativeIndexPublished(request,end,wf)){a.requireLive();return Optional.empty();}
        var held=acquire?jobs.retainNativeIndex(request,end,wf):jobs.heldNativeIndex(request,end,wf);
        var original=MetaGenerationJobs.restore(held.original());
        var v=MetaNativeIndexEvidence.replayHeld(held,rank->Optional.of(jobs.nativeIndexReceipt(held,rank,end,wf)));
        // Work shards authenticate the complete graph but are never public index objects.
        var members=v.outputs().stream().filter(o->o.scope()!=org.pangrova.generation.api.enums.GenerationOutputScope.WORK_UNIT).toList();
        var window=new NativeIndexWindow(v.manifest(),original.dispatch(),v.splits(),members);
        var storage=window.originalBinding().getOriginalIndexStorage();
        org.pangrova.server.bootstrap.NativeIndexDeploymentInputs.requireOriginalJobId(reader.geometry().root(),s.tenant(),held.original().artifact(),
                held.original().generation(),storage.getRootUri());
        if(!reader.geometry().authorityFor(storage.getRootUri()).equals(storage))throw denied();
        a.requireLive();return Optional.of(window);
    }
    @Override public Optional<NativeIndexWindow> open(String tenant,LiveRead owner,String source,String snapshot,String artifact,String generation){
        try{
            var b=bind(owner.anchor().executionId(),tenant,owner.principal(),source,Optional.of(owner));if(b.isEmpty())return Optional.empty();
            var selected=b.orElseThrow();
            var rows=selected.directory().rows().stream().filter(r->r.id().toString().equals(artifact)&&Integer.toString(r.generation()).equals(generation)
                    && Long.toString(r.definition().snapshot().snapshotId()).equals(snapshot)).toList();
            if(rows.size()>1)throw denied();return rows.isEmpty()?Optional.empty():verify(selected,rows.get(0),false);
        }catch(IOException e){throw new UncheckedIOException(e);}
    }
    @Override public List<IndexDescriptor> candidates(String query,String tenant,String principal,String table,String column,List<SplitSourceDescriptor> sources,Map<String,Long> snapshots){
        try{
            String sql=originalSql.apply(query);if(sql==null||sql.length()>16384||!supported(sql,table,column)&&!MetaNativeTextQuery.accepts(sql,table,column))return List.of();
            var b=bind(query,tenant,principal,table,Optional.empty());if(b.isEmpty())return List.of();var selected=b.orElseThrow();
            var entries=new java.util.ArrayList<IndexDescriptor>();
            for(var row:selected.directory().rows()){
                if(!row.definition().columns().equals(List.of(column))||!fits(row.definition().type(),sql,table,column))continue;
                var planned=descriptor(selected,row,false);
                boolean generated = IndexAwareSplitFetcher.originalGeneratedVector(planned, sources, snapshots);
                if (!generated && !IndexAwareSplitFetcher.originalPhysicalIndex(planned, sources, snapshots)) continue;
                var window = verify(selected, row, true);
                if (window.isEmpty()) continue;
                var manifest = window.orElseThrow().manifest();
                var dependency = manifest.dependencySet().nativeGeneratedVectorIdentity(
                        manifest.sourceId(), manifest.sourceSnapshot());
                if (generated != dependency.isPresent()
                        || generated && !dependency.orElseThrow().publication().targetColumn().equals(column)) throw denied();
                entries.add(descriptor(selected,row,true));
            }
            return List.copyOf(entries);
        }catch(IOException e){throw new UncheckedIOException(e);}
    }
    private static IllegalStateException denied(){return new IllegalStateException("Native index lacks its enrolled reader or current original SELECT");}
}
