package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official SDK metadata write and independent reopen of a zero-file positive snapshot.
 * This intentionally does not claim the external provider/Meta production qualification. */
class IcebergPrivateEmptyGenerationTest {
    @TempDir Path dir;

    @Test void officialEmptyInitialAppendAuthorsPositiveSnapshotAndReopensExactly() throws Exception {
        String root=Files.createDirectories(dir.resolve("physical")).toAbsolutePath().toString();
        Files.createDirectories(Path.of(root,"metadata"));
        var schema=new Schema(Types.NestedField.required(1,"id",Types.LongType.get()));
        var base=TableMetadata.newTableMetadata(schema,PartitionSpec.unpartitioned(),root,Map.of("format-version","2"));
        var initial=root+"/metadata/00000-original.metadata.json";
        TableMetadataParser.write(base,new Local().newOutputFile(initial));
        var original=TableMetadataParser.read(new Local(),initial);
        assertThat(original.currentSnapshot()).isNull();
        var candidate=new Candidate(root,original);
        new BaseTable(candidate,"private-generation").newAppend().set("original-private-generation","zero").commit();
        var reopened=new BaseTable(new StaticTableOperations(TableMetadataParser.read(new Local(),candidate.uri),new Local()),
                "independent-reopen");
        var snapshot=reopened.currentSnapshot();
        assertThat(candidate.committed).isTrue();
        assertThat(snapshot.snapshotId()).isPositive();
        assertThat(snapshot.sequenceNumber()).isEqualTo(1);
        assertThat(snapshot.parentId()).isNull();
        assertThat(snapshot.operation()).isEqualTo("append");
        assertThat(snapshot.summary()).containsEntry("original-private-generation","zero");
        assertThat(snapshot.allManifests(reopened.io())).isEmpty();
        assertThat(reopened.schema().asStruct()).isEqualTo(schema.asStruct());
        try(var files=reopened.newScan().planFiles()){
            assertThat(files.iterator().hasNext()).isFalse();
        }
    }

    private static final class Local implements FileIO {
        @Override public InputFile newInputFile(String name){return org.apache.iceberg.Files.localInput(name);}
        @Override public OutputFile newOutputFile(String name){return org.apache.iceberg.Files.localOutput(name);}
        @Override public void deleteFile(String name){throw new AssertionError("Unexpected SDK delete of original object");}
    }

    /** Match original SDK candidate semantics: one immutable metadata commit; independently reopen its actual bytes. */
    private static final class Candidate implements TableOperations {
        final Local io=new Local();
        final String root;
        final String uri;
        TableMetadata current;
        boolean committed;
        Candidate(String root,TableMetadata base){this.root=root;this.current=base;this.uri=root+"/metadata/00001-candidate.metadata.json";}
        @Override public TableMetadata current(){return current;}
        @Override public TableMetadata refresh(){return current;}
        @Override public FileIO io(){return io;}
        @Override public LocationProvider locationProvider(){return LocationProviders.locationsFor(root,current.properties());}
        @Override public String metadataFileLocation(String file){return root+"/metadata/"+file;}
        @Override public void commit(TableMetadata original,TableMetadata next){
            if(committed||current!=original)throw new AssertionError("Unexpected second candidate");
            TableMetadataParser.write(next,io.newOutputFile(uri));
            current=TableMetadataParser.read(io,uri);
            committed=true;
        }
    }
}
