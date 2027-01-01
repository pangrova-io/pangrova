package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import java.util.HexFormat;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentSuccessorParent;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;

/** Reopen exactly the current SQL-accepted native root. This does not authorize a member read. */
record MetaBlobParent(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure, ByteString semanticSchema) {
    static MetaBlobParent from(CatalogDescriptor descriptor, SourceTableState source, Observed row) {
        var b=row.blobParent().orElseThrow();
        var origin=b.origin();
        if (source.version()!=row.version() || source.rows()!=row.rows() || row.parent().isPresent()
                || !source.tableId().equals(row.physicalId()) || !source.datasetUri().equals(row.uri())
                || source.generation()!=row.generation() || row.revision()!=source.revision()
                || row.version()<=0 || row.rows()<=0 || !row.schema().equals(ByteString.copyFrom(source.schemaSha256()))) {
            throw new SecurityException("Blob native head does not match the original immutable declaration");
        }
        var ref=new AcceptedSourceSnapshot(descriptor.sourceDeclaration().deployment(),source.key().tenant(),
                source.tableId(),source.generation(),source.datasetUri(),source.version(),
                "_pangrova/prepared/"+b.fingerprint()+".manifest",hex(b.manifest().sha256()).toByteArray(),
                source.schemaSha256(),b.manifest().revision().sizeBytes(),"V2",b.fingerprint(),descriptor.revision(),row.storageScope());
        var root=LanceBlobExtentRoot.newBuilder().setFormatVersion(1)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(ref)))
                .setPublicationIntentSha256(hex(b.fingerprint())).setVersion(row.version()).setRows(row.rows())
                .setDataObjects(b.members()).setDataBytes(b.dataBytes()).setBlobFieldId(b.field())
                .setRowRootSha256(hex(b.rowRoot())).setMemberRootSha256(hex(b.extentRoot()))
                .setPackIndexSha256(hex(origin.indexSha256())).setPackIndexBytes(origin.indexBytes())
                .setPackBytes(origin.pack().revision().sizeBytes()).setPackSha256(hex(origin.pack().sha256()));
        origin.parentPackSha256().ifPresent(sha -> root.setParentPackSha256(hex(sha)));
        return new MetaBlobParent(ref,AcceptedSourceClosure.extentPack(ref,b.manifest(),root.build(),origin.pack()),
                hex(b.semanticSchema()));
    }

    org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot held(SourceTableState source) {
        return new org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot(
                new org.pangrova.connector.api.metadata.SourceSnapshot(source,reference),closure,semanticSchema);
    }

    LanceBlobExtentSuccessorParent successor(CatalogExecutionBinding catalog) {
        return LanceBlobExtentSuccessorParent.original(reference,closure,semanticSchema,catalog);
    }

    private static ByteString hex(String value) { return ByteString.copyFrom(HexFormat.of().parseHex(value)); }
}
