package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original F20 one/two Paimon *partitions*, not separate buckets standing in for a partition. */
public final class ProcessPaimonPartitionCompaction {
    static final String CREATE = "CREATE TABLE lake.db.docs (id BIGINT, region VARCHAR) PARTITIONED BY (region)"
            +" WITH ('file.format'='parquet','manifest.merge-min-count'='1000')";
    private static final SourceTableKey KEY=new SourceTableKey(ProcessSecurityAuthority.TENANT,new SchemaTableName("db","docs"));
    private ProcessPaimonPartitionCompaction(){}
    static int minimum(){
        int n=new CoreOptions(Options.fromMap(java.util.Map.of())).compactionMinFileNum();
        assertThat(n).isBetween(2,16);return n;
    }
    static void configure(IndependentLocalProcesses p){
        long bytes=Math.multiplyExact((long)minimum(),new CoreOptions(Options.fromMap(java.util.Map.of())).targetFileSize(false));
        p.qualifyOriginalPartitionCompaction(minimum(),Math.max(16_000_000,bytes));
    }
    interface Native {
        void read(PaimonRetainedPublication publication,Snapshot.CommitKind kind,List<String> expected,int partitions)throws Exception;
        void replace(List<PaimonRetainedPublication> originals)throws Exception;
    }
    public static void s3(Path directory,boolean two)throws Exception{
        IndependentPaimonCompactionE2ETest.withOriginalPartitionCatalog(directory,CREATE,ProcessPaimonPartitionCompaction::configure,(processes,objects)->{
            var source=processes.paimon("lake");
            run(processes,two,new Native(){
                public void read(PaimonRetainedPublication cut,Snapshot.CommitKind kind,List<String> expected,int partitions)throws Exception{
                    var options=IndependentPaimonCompactionE2ETest.exactMirror(source,objects,directory,cut);
                    try(var sdk=CatalogFactory.createCatalog(CatalogContext.create(options))){
                        verify((FileStoreTable)sdk.getTable(Identifier.create("default","docs")),cut,kind,expected,partitions);
                    }
                }
                public void replace(List<PaimonRetainedPublication> cuts){
                    var replaced=new HashSet<String>();
                    for(var cut:cuts)for(var member:source.original(cut).members()){
                        if(!replaced.add(member.uri()))continue;
                        var address=URI.create(member.uri());
                        var response=objects.putObject(r->r.bucket(address.getHost()).key(address.getRawPath().substring(1)),
                                software.amazon.awssdk.core.sync.RequestBody.fromBytes(new byte[]{9}));
                        assertThat(response.versionId()).isNotBlank().isNotEqualTo(member.version());
                    }
                    assertThat(replaced).isNotEmpty();
                }
            });
        });
    }
    static void verify(FileStoreTable table,PaimonRetainedPublication original,Snapshot.CommitKind kind,List<String> expected,int groups)throws Exception{
        assertThat(table.partitionKeys()).containsExactly("region");
        var snapshot=table.latestSnapshot().orElseThrow();
        assertThat(snapshot.id()).isEqualTo(original.snapshot());assertThat(snapshot.commitKind()).isEqualTo(kind);
        var builder=table.newReadBuilder();var plan=builder.newScan().plan();
        if(kind==Snapshot.CommitKind.COMPACT)assertThat(plan.splits()).hasSize(groups);
        var values=new ArrayList<String>();
        try(var rows=builder.newRead().createReader(plan).toCloseableIterator()){
            while(rows.hasNext()){var row=rows.next();values.add(row.getLong(0)+":"+row.getString(1));}
        }
        assertThat(values).containsExactlyInAnyOrderElementsOf(expected);
    }
    static void run(IndependentLocalProcesses processes,boolean two,Native nativeFiles)throws Exception{
        var source=processes.paimon("lake");
        processes.command(CREATE,ResultProtocol.GRPC_TLS);
        int n=minimum(),groups=two?2:1;
        var values=new ArrayList<String>();var firstRows=new ArrayList<String>();
        PaimonRetainedPublication first=null;
        for(int i=0;i<n;i++){
            long id=i==0?101:i==1?202:300L+i;
            var sql="INSERT INTO lake.db.docs VALUES ("+id+",'west')"+(two?",("+(10000+id)+",'east')":"");
            processes.command(sql,ResultProtocol.GRPC_TLS);values.add(id+":west");if(two)values.add((10000+id)+":east");
            if(i==0){first=source.select(KEY,OptionalLong.empty()).orElseThrow().publication();firstRows.addAll(values);}
        }
        var before=source.select(KEY,OptionalLong.empty()).orElseThrow().publication();UUID run;
        try(var connection=processes.openJdbc();var sql=connection.createStatement();var rs=sql.executeQuery("COMPACT lake.db.docs")){
            assertThat(rs.next()).isTrue();run=UUID.fromString(rs.getString("task_id"));
            assertThat(rs.getLong("files_compacted")).isEqualTo((long)n*groups);
            assertThat(rs.getLong("files_produced")).isEqualTo(groups);assertThat(rs.next()).isFalse();
        }
        var after=source.select(KEY,OptionalLong.empty()).orElseThrow().publication();
        assertThat(after.root()).isEqualTo(before.root());assertThat(after.snapshot()).isEqualTo(before.snapshot()+1);
        var pages=source.pages(before,after,run);assertThat(pages).hasSize(groups);
        var inventories=new HashSet<String>();var tasks=new HashSet<String>();long bytes=0,outputBytes=0;
        for(var page:pages){
            assertThat(page.groups()).hasSize(1);var group=page.plan().groups().get(0);var stage=page.groups().get(0);
            assertThat(group.inputFiles()).isEqualTo(n);assertThat(inventories.add(group.inputInventorySha256())).isTrue();
            assertThat(tasks.add(stage.task())).isTrue();assertThat(stage.receipt().identity().inputInventorySha256()).isEqualTo(group.inputInventorySha256());
            assertThat(stage.receipt().outputFiles()).isOne();assertThat(stage.receipt().outputBytes()).isPositive();
            bytes=Math.addExact(bytes,group.inputBytes());outputBytes=Math.addExact(outputBytes,stage.receipt().outputBytes());
        }
        assertThat(bytes).isEqualTo(dataBytes(source,before));
        assertThat(outputBytes).isEqualTo(dataBytes(source,after));
        var firstCut=java.util.Objects.requireNonNull(first);
        nativeFiles.read(before,Snapshot.CommitKind.APPEND,values,groups);
        nativeFiles.read(after,Snapshot.CommitKind.COMPACT,values,groups);
        nativeFiles.replace(List.of(firstCut,before,after));
        for(var cut:List.of(firstCut,before,after))
            assertThat(source.select(KEY,OptionalLong.of(cut.snapshot())).orElseThrow().publication()).isEqualTo(cut);
        nativeFiles.read(firstCut,Snapshot.CommitKind.APPEND,firstRows,groups);
        nativeFiles.read(before,Snapshot.CommitKind.APPEND,values,groups);
        nativeFiles.read(after,Snapshot.CommitKind.COMPACT,values,groups);
    }
    private static long dataBytes(ProcessPaimonCatalog source,PaimonRetainedPublication cut){
        return source.original(cut).members().stream().filter(m->m.uri().endsWith(".parquet")
                ||m.uri().endsWith(org.apache.paimon.io.DataFilePathFactory.INDEX_PATH_SUFFIX)).mapToLong(m->m.bytes()).sum();
    }
}
