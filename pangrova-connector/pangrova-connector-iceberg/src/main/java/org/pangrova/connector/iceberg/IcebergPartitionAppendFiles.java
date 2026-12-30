package org.pangrova.connector.iceberg;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergPartitionAppendReceipt;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

/** The elected Worker and the writer reopening its immutable journal decode the same official DataFiles. */
final class IcebergPartitionAppendFiles {
    private IcebergPartitionAppendFiles() {}

    static byte[] elected(IcebergIssuedWrite allocation,IcebergOutputTableHandle handle,TableMetadata table,
            byte[] sdk,Map<String,CatalogObjectMembership.Receipt> physical,ObjectLocation location) {
        var roster = allocation.identityPartitions().orElseThrow();
        var layout=IcebergIdentityAppendLayout.of(table.schema(),table.spec());
        var selected=IcebergFragmentParser.committedOriginalDataFiles(table.spec(),handle,sdk,IcebergPublicationOperation.APPEND);
        if (selected.size()!=roster.tuples().size() || !physical.keySet().equals(java.util.Set.copyOf(allocation.uris())))
            throw changed();
        var files=new HashMap<String,DataFile>();
        for(var file:selected) {
            layout.requireFile(allocation,roster,file);
            if(files.putIfAbsent(file.location(),file)!=null) throw changed();
        }
        var objects=new ArrayList<CatalogObjectMembership.ExactReceipt>();
        var fragments=new ArrayList<byte[]>();
        for (var uri:allocation.uris()) {
            var actual=physical.get(uri);
            var file=files.get(uri);
            if (file==null || actual==null || !actual.uri().equals(uri)
                    || !actual.namespaceId().equals(allocation.scope().namespaceId())
                    || actual.bytes()!=file.fileSizeInBytes()) throw changed();
            var relative=uri.substring(allocation.scope().tableRoot().length()+1);
            objects.add(new CatalogObjectMembership.ExactReceipt(uri,
                    location.exactRevision(relative,actual.version(),actual.bytes()),actual.sha256()));
            fragments.add(("["+ContentFileParser.toJson(file,table.spec())+"]").getBytes(StandardCharsets.UTF_8));
        }
        return IcebergPartitionAppendReceipt.issued(allocation,objects,fragments).encode();
    }

    static List<DataFile> reopen(IcebergOutputTableHandle handle,PartitionSpec spec,byte[] wire,
            IcebergPublicationOperation operation) {
        if(operation!=IcebergPublicationOperation.APPEND || !IcebergOutputTableHandle.MODE_INSERT.equals(handle.writeMode()))
            throw changed();
        var receipt=IcebergPartitionAppendReceipt.decode(wire);
        var layout=IcebergIdentityAppendLayout.of(IcebergTableHandleFactory.parseSchema(handle),spec);
        var roster=receipt.roster();
        if(roster.specId()!=layout.specId() || roster.sourceId()!=layout.sourceId() || roster.fieldId()!=layout.fieldId())
            throw changed();
        var objects=receipt.objects(); var fragments=receipt.fragments();var out=new ArrayList<DataFile>();
        for(int i=0;i<fragments.size();i++) {
            var selected=IcebergFragmentParser.committedOriginalDataFiles(spec,handle,fragments.get(i),operation);
            if(selected.size()!=1)throw changed();
            var file=selected.get(0); var tuple=roster.tuples().get(i);var object=objects.get(i);
            if(file.specId()!=spec.specId() || file.content()!=org.apache.iceberg.FileContent.DATA
                    || file.format()!=org.apache.iceberg.FileFormat.PARQUET || file.partition().size()!=1
                    || !java.util.Objects.equals(tuple.value(),file.partition().get(0,Long.class))
                    || tuple.rows()!=file.recordCount() || !file.location().equals(object.uri())
                    || file.fileSizeInBytes()!=object.revision().sizeBytes()) throw changed();
            out.add(file);
        }
        return List.copyOf(out);
    }

    private static IllegalArgumentException changed() {
        return new IllegalArgumentException("Original Iceberg partition descriptor differs from selected SQL and physical object");
    }
}
