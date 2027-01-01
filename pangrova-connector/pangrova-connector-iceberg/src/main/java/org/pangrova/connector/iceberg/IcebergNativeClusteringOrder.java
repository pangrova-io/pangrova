package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.util.JsonUtil;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.ClusteringOrderDraft;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

/** Pure official SDK metadata transition; only the original Meta owner can later publish the candidate. */
final class IcebergNativeClusteringOrder {
    private IcebergNativeClusteringOrder() {}

    static ClusteringOrderDraft prepare(UUID uuid, String root, MetadataObject original,
            List<String> columns, ClusteringMode mode, UUID operation) {
        var before=IcebergOriginalMetadata.read(uuid,root,original);
        var expected=plan(before,original.receipt().uri(),columns,mode,operation);
        var uri=root+"/metadata/"+operation+IcebergPublicationMetadata.extension(expected);
        if(uri.equals(original.receipt().uri())) throw denied();
        IcebergPublicationMetadata.requireWritable(expected,uri);
        var output=new InMemoryOutputFile(uri);
        TableMetadataParser.write(expected,output);
        return new ClusteringOrderDraft(uri,output.toByteArray(),uuid,before.currentSnapshot().snapshotId());
    }

    static void verify(UUID uuid,String root,MetadataObject original,MetadataObject candidate,
            List<String> columns,ClusteringMode mode,UUID operation) {
        if(!original.receipt().revision().scopeSha256().equals(candidate.receipt().revision().scopeSha256())
                || original.receipt().revision().equals(candidate.receipt().revision()))throw denied();
        var before=IcebergOriginalMetadata.read(uuid,root,original);
        var expected=plan(before,original.receipt().uri(),columns,mode,operation);
        var actual=IcebergOriginalMetadata.read(uuid,root,candidate);
        if(!candidate.receipt().uri().equals(root+"/metadata/"+operation+IcebergPublicationMetadata.extension(expected))
                || !actual.previousFiles().equals(expected.previousFiles()))throw denied();
        try {
            var a=(ObjectNode)JsonUtil.mapper().readTree(TableMetadataParser.toJson(actual));
            var b=(ObjectNode)JsonUtil.mapper().readTree(TableMetadataParser.toJson(expected));
            // The SDK owns the actual wall clock. No schema/spec/snapshot/ref/property change is omitted.
            a.remove("last-updated-ms");b.remove("last-updated-ms");
            if(!a.equals(b))throw denied();
        } catch(IOException failure) { throw new IllegalArgumentException("Unverifiable clustering declaration",failure); }
    }

    private static TableMetadata plan(TableMetadata before,String uri,List<String> columns,ClusteringMode mode,UUID operation) {
        if(before.currentSnapshot()==null || before.currentSnapshot().snapshotId()<=0 || operation.equals(new UUID(0,0)))throw denied();
        var fields=IcebergClusteringDefinition.columns(before.schema(),columns,mode);
        var sort=SortOrder.builderFor(before.schema());
        if(mode==ClusteringMode.LINEAR)columns.forEach(name->sort.asc(name,NullOrder.NULLS_LAST));
        var next=SortOrder.unsorted();
        if(mode==ClusteringMode.LINEAR)next=sort.build();
        var properties=new HashMap<>(before.properties());
        properties.putAll(IcebergClusteringDefinition.properties(fields,mode,operation));
        return TableMetadata.buildFrom(before).setDefaultSortOrder(next).setProperties(properties)
                .setPreviousFileLocation(uri).build();
    }
    private static IllegalArgumentException denied(){return new IllegalArgumentException("Clustering declaration differs from the original exact Iceberg head");}
}
