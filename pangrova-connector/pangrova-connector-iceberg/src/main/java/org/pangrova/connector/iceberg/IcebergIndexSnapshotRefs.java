package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.util.JsonUtil;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.connector.api.metadata.ManagedIndexSnapshotRefs;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Only the original index owner tag may change. Catalog selection and CAS remain with Meta. */
final class IcebergIndexSnapshotRefs {
    private IcebergIndexSnapshotRefs() {}
    static boolean present(ManagedIndexSnapshotRefs.Owner o,TableMetadata m) {
        if(!m.uuid().equals(o.tableUuid().toString())||!m.location().equals(o.root())
                ||m.snapshot(o.snapshot())==null||m.currentSnapshot()==null)throw denied();
        var ref=m.refs().get(tag(o));
        if(ref==null)return false;
        if(!ref.isTag()||ref.snapshotId()!=o.snapshot()||!Long.valueOf(Long.MAX_VALUE).equals(ref.maxRefAgeMs())
                ||ref.minSnapshotsToKeep()!=null || ref.maxSnapshotAgeMs()!=null)throw denied();
        return true;
    }
    static Optional<ManagedIndexSnapshotRefs.Candidate> prepare(ManagedIndexSnapshotRefs.Owner o,
            MetadataObject before,boolean attach,UUID transaction){
        var base=IcebergOriginalMetadata.read(o.tableUuid(),o.root(),before);
        if(transaction.equals(new UUID(0,0)))throw denied();
        if(present(o,base)==attach)return Optional.empty();
        var builder=TableMetadata.buildFrom(base);
        if(attach)builder.setRef(tag(o),SnapshotRef.tagBuilder(o.snapshot()).maxRefAgeMs(Long.MAX_VALUE).build());
        else builder.removeRef(tag(o));
        var next=builder.setPreviousFileLocation(before.receipt().uri()).build();
        var uri=o.root()+"/metadata/"+transaction+IcebergPublicationMetadata.extension(next);
        if(uri.equals(before.receipt().uri()))throw denied();
        verify(o,base,next,attach,before.receipt().uri());
        IcebergPublicationMetadata.requireWritable(next,uri);
        var output=new InMemoryOutputFile(uri);TableMetadataParser.write(next,output);
        return Optional.of(new ManagedIndexSnapshotRefs.Candidate(uri,output.toByteArray()));
    }
    static void verify(ManagedIndexSnapshotRefs.Owner o,MetadataObject before,MetadataObject after,boolean attach){
        if(before.receipt().uri().equals(after.receipt().uri()) || before.receipt().revision().equals(after.receipt().revision()))throw denied();
        verify(o,IcebergOriginalMetadata.read(o.tableUuid(),o.root(),before),
                 IcebergOriginalMetadata.read(o.tableUuid(),o.root(),after),attach,before.receipt().uri());
    }
    private static void verify(ManagedIndexSnapshotRefs.Owner o,TableMetadata base,TableMetadata next,boolean attach,String oldUri){
        if(present(o,base)==attach||present(o,next)!=attach)throw denied();
        var refs=new HashMap<>(base.refs());
        if(attach)refs.put(tag(o),SnapshotRef.tagBuilder(o.snapshot()).maxRefAgeMs(Long.MAX_VALUE).build());else refs.remove(tag(o));
        if(!refs.equals(next.refs())||next.previousFiles().isEmpty()
                ||!next.previousFiles().get(next.previousFiles().size()-1).file().equals(oldUri))throw denied();
        // Independently use the same official SDK to calculate the precise history window and previous timestamp.
        // A proper suffix is not enough: a substituted file could otherwise discard still-retained metadata.
        var expected=TableMetadata.buildFrom(base);
        if(attach)expected.setRef(tag(o),refs.get(tag(o)));else expected.removeRef(tag(o));
        var expectedLog=expected.setPreviousFileLocation(oldUri).build().previousFiles();
        if(!next.previousFiles().equals(expectedLog)||next.lastUpdatedMillis()<base.lastUpdatedMillis())throw denied();
        try{
            var a=(ObjectNode)JsonUtil.mapper().readTree(TableMetadataParser.toJson(base));
            var b=(ObjectNode)JsonUtil.mapper().readTree(TableMetadataParser.toJson(next));
            var excluded=List.of("refs","metadata-log","last-updated-ms");a.remove(excluded);b.remove(excluded);
            if(!a.equals(b))throw denied();
        }catch(IOException e){throw new IllegalArgumentException("Cannot recheck durable Iceberg metadata",e);}
    }
    static boolean exact(List<ManagedIndexSnapshotRefs.Owner> expected,MetadataObject committed) {
        if(expected.isEmpty()||expected.size()>64)throw denied();
        var first=expected.get(0);var actual=IcebergOriginalMetadata.read(first.tableUuid(),first.root(),committed);
        if(expected.stream().anyMatch(o->!o.index().equals(first.index())||!o.tableUuid().equals(first.tableUuid())||!o.root().equals(first.root())))throw denied();
        var names=expected.stream().map(IcebergIndexSnapshotRefs::tag).collect(java.util.stream.Collectors.toUnmodifiableSet());
        if(names.size()!=expected.size()||!expected.stream().allMatch(o->present(o,actual)))return false;
        String scope=SnapshotPinTags.indexPrefix(first.index().toString());
        return actual.refs().keySet().stream().filter(n->n.regionMatches(true,0,scope,0,scope.length())).collect(java.util.stream.Collectors.toSet()).equals(names);
    }
    private static String tag(ManagedIndexSnapshotRefs.Owner o){
        return SnapshotPinTags.forSnapshot(o.index().toString(),o.generation(),o.attempt(),Long.toString(o.snapshot()));
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Changed original Iceberg index tag or non-reference table state");}
}
