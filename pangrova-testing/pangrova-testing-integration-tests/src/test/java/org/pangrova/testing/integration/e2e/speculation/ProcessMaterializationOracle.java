package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Physical;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

/** Real public CLI, original Meta capture/history and official SDK exact-version membership oracle. */
final class ProcessMaterializationOracle {
    private static final Logger LOG = LoggerFactory.getLogger(ProcessMaterializationOracle.class);

    private ProcessMaterializationOracle() {}

    static UUID assertPublished(IndependentLocalProcesses processes,String name,String kind,UUID base,
            Long... expected)throws Exception{
        var before=processes.publication(name).orElseThrow();
        var active=before.active().orElseThrow();
        var read=processes.query("SELECT id FROM "+name+" ORDER BY id",GRPC_TLS);
        assertThat(read.output().lines().filter(line->line.startsWith("|")).skip(1)
                .map(line->Long.valueOf(line.split("\\|")[1].trim())).toList()).containsExactly(expected);

        // Unique immutable generations do not roll back: the same exact active
        // generation before/after the SQL query closes the original reader check.
        var physical=processes.materializationPhysical(name,active.id());
        var capture=physical.generation();
        assertThat(capture.generation()).isEqualTo(active.id());
        assertThat(capture.incarnation()).isEqualTo(before.incarnation());
        assertThat(capture.generationRevision()).isEqualTo(active.revision());
        assertThat(capture.tableUuid()).isEqualTo(active.tableUuid());
        assertThat(capture.commitFingerprint()).isEqualTo(active.fingerprint());
        assertThat(capture.metadataLocationSha256()).isEqualTo(active.metadataLocationSha256());
        assertThat(physical.kind()).isEqualTo(kind);
        assertThat(physical.baseGeneration().orElse(null)).isEqualTo(base);

        try(var io=new OriginalFiles(processes,physical)){
            var metadata=TableMetadataParser.read(io.newInputFile(physical.metadataUri()));
            assertThat(metadata.uuid()).isEqualTo(capture.tableUuid().toString());
            assertThat(metadata.location()).isEqualTo(physical.root());
            var snapshot=metadata.currentSnapshot();
            assertThat(snapshot).isNotNull();
            assertThat(snapshot.snapshotId()).isEqualTo(capture.nativeSnapshot());
            var manifestList=snapshot.manifestListLocation();
            var manifestHash=io.receipt(manifestList).sha256();
            assertThat(Sha256Digests.sha256Hex(io.read(manifestList))).isEqualTo(manifestHash);
            for(var manifest:snapshot.allManifests(io)) io.read(manifest.path());
            var table=new BaseTable(new StaticTableOperations(metadata,io),name);
            try(var files=table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()){
                for(var task:files){
                    assertThat(task.deletes()).isEmpty();
                    io.receipt(task.file().location());
                }
            }
            var ids=new ArrayList<Long>();
            try(var rows=IcebergGenerics.read(table).useSnapshot(snapshot.snapshotId()).build()){
                for(var row:rows) ids.add(row.get(0,Long.class));
            }
            assertThat(ids).containsExactlyInAnyOrder(expected);
            // Querying an apparently readable file is not proof of the whole
            // published generation. Verify that the SDK consumed its exact full roster.
            assertThat(io.receipts.size()).isEqualTo(physical.membership().originalMemberCount());
            var after=processes.materializationPhysical(name,active.id());
            assertThat(after.generation()).isEqualTo(capture);
            LOG.info("event=materialization_verified queryId={} generation={} attempt={} snapshot={} manifest={}",
                    read.queryId(),capture.generation(),capture.generation(),
                    snapshot.snapshotId(),manifestHash);
            return capture.generation();
        }
    }

    /** All metadata, manifest lists, manifests and data are authorized through
     * the same real immutable Native archive. No provider latest path or JDBC catalog. */
    private static final class OriginalFiles implements FileIO {
        private final transient IndependentLocalProcesses processes;
        private final transient Physical physical;
        private final transient byte[] archive;
        private final transient Map<String,Receipt> receipts=new HashMap<>();
        private final transient Map<String,byte[]> bytes=new HashMap<>();

        OriginalFiles(IndependentLocalProcesses processes,Physical physical)throws IOException {
            this.processes=processes;
            this.physical=physical;
            var member=physical.membership();
            var ref=member.exactRevision();
            var namespace=StorageObjectScope.canonical("s3",member.namespace().rootUri());
            String uri=StorageObjectScope.object("s3",member.namespace().rootUri(),
                    "s3://"+namespace.getRawAuthority()+"/"+ref.objectKey());
            this.archive=processes.readMaterializationObject(uri,ref,member.originalObjectSha256());
        }
        private void current(){
            var end=physical.wire().getObservationExpiresAt();
            if(!Instant.ofEpochSecond(end.getEpochSecond(),end.getNano()).isAfter(Instant.now())){
                throw new SecurityException("Expired physical publication proof");
            }
        }
        Receipt receipt(String uri){
            return receipts.computeIfAbsent(uri,key->{
                try {
                    current();
                    var member=physical.membership();
                    var original=member.find(key,member.exactRevision(),new ByteArrayInputStream(archive),this::current).orElseThrow(
                            ()->new IOException("SDK requested an object outside its exact original publication"));
                    if(!original.uri().equals(key))throw new IOException("Changed original SDK member");
                    if(key.equals(physical.metadataUri())){
                        var metadata=physical.generation().metadata();
                        if(!original.version().equals(metadata.revision().versionId())
                                ||original.bytes()!=metadata.revision().sizeBytes()
                                ||!original.sha256().equals(metadata.contentSha256())){
                            throw new IOException("Native archive primary metadata differs from Meta head");
                        }
                    }
                    return original;
                }catch(IOException failure){throw new UncheckedIOException(failure);}
            });
        }
        byte[] read(String uri){
            return bytes.computeIfAbsent(uri,key->{
                try {
                    var member=receipt(key);
                    var scope=StorageObjectScope.canonical("s3",key);
                    var ref=new ExactObjectRevision(StorageType.S3,member.namespaceId(),
                            scope.getRawPath().substring(1),member.version(),member.bytes());
                    var value=processes.readMaterializationObject(key,ref,member.sha256());
                    current();
                    return value;
                }catch(IOException failure){throw new UncheckedIOException(failure);}
            });
        }
        @Override public InputFile newInputFile(String path){return new InMemoryInputFile(path,read(path));}
        @Override public InputFile newInputFile(String path,long length){
            var file=newInputFile(path);
            if(file.getLength()!=length)throw new IllegalArgumentException("Changed exact SDK member size");
            return file;
        }
        @Override public OutputFile newOutputFile(String path){throw new UnsupportedOperationException("Read-only original SDK oracle");}
        @Override public void deleteFile(String path){throw new UnsupportedOperationException("Read-only original SDK oracle");}
        @Override public void close(){bytes.clear();receipts.clear();}
    }
}
