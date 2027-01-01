// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Exact original CREATE INDEX (id) USING BTREE storage=format, OSS/single only.
 * An authenticated source observation grants no right to run Native, publish, or read the index. */
public record LanceOfficialBtreeSource(SourceCatalogIntentCodec.DdlOwner owner, String acceptance,
        LanceDeclarationClient.Name name, SourcePublicationIntentCodec.SourceIdentity source,
        String index, long version, String originalFingerprint) {
    public LanceOfficialBtreeSource {
        Objects.requireNonNull(owner);
        if (!source.tenant().equals(name.tenant()) || !source.catalog().equals(name.catalog())
                || !source.schema().equals(name.schema()) || !source.table().equals(name.table())
                || !source.deploymentIncarnation().equals(name.catalogIncarnation())
                || source.deploymentRevision() != name.catalogRevision() || name.authorizationRevision() <= 0
                || !source.datasetUri().startsWith("oss://") || version < 1 || version > 256
                || index == null || !index.matches("[A-Za-z0-9_]{1,256}")) {
            throw SourceAuthorityChecks.invalid("Invalid exact original OSS BTree DDL");
        }
        SourceCatalogIntentCodec.digestBytes(acceptance);
        SourceCatalogIntentCodec.digestBytes(originalFingerprint);
    }
    public ByteString canonical() {
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            out.writeInt(0x4c4f4231); // LOB1
            SourceCatalogIntentCodec.writeOwner(out,owner);
            out.write(SourceCatalogIntentCodec.digestBytes(acceptance));
            SourceCatalogIntentCodec.text(out,source.tenant(),512);
            SourceCatalogIntentCodec.text(out,name.principal(),512);
            SourcePublicationIntentCodec.writeSourceIdentity(out,source);
            out.writeLong(name.authorizationRevision());
            SourceCatalogIntentCodec.text(out,index,256);
            out.writeLong(version);
            out.write(SourceCatalogIntentCodec.digestBytes(originalFingerprint));
        }));
    }
    /** Immutable capture digest for an already selected physical source, not a second SQL subject. */
    public String physicalSha256() {
        return HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(
                SourceCatalogIntentCodec.ascii("PANGROVA-META-LANCE-OFFICIAL-OSS-BTREE-CREATE-V1\0"),
                canonical().toByteArray()));
    }
    /** The one signed SQL. The explicit snapshot always predates this query's accepted admission. */
    public record Logical(SourceCatalogIntentCodec.DdlOwner owner,String acceptance,LanceDeclarationClient.Name name,
            String index,long version) {
        public Logical {
            Objects.requireNonNull(owner);Objects.requireNonNull(name);SourceCatalogIntentCodec.digestBytes(acceptance);
            if(version<1 || version>256 || name.catalogRevision()<1 || name.authorizationRevision()<1
                    || index==null || !index.matches("[A-Za-z0-9_]{1,256}")
                    || java.util.stream.Stream.of(name.principal(),name.tenant(),name.catalog(),name.catalogIncarnation(),
                            name.schema(),name.table()).anyMatch(v->v==null || v.isEmpty() || v.equals("*") || v.chars().anyMatch(Character::isISOControl))) {
                throw SourceAuthorityChecks.invalid("Invalid original logical OSS BTree DDL");
            }
        }
        public ByteString canonical() {
            return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out->{
                out.writeInt(0x4c4f4230);SourceCatalogIntentCodec.writeOwner(out,owner);
                out.write(SourceCatalogIntentCodec.digestBytes(acceptance));
                SourceCatalogIntentCodec.text(out,name.tenant(),512);SourceCatalogIntentCodec.text(out,name.principal(),512);
                for(var part:List.of(name.tenant(),name.catalog(),name.schema(),name.table()))SourceCatalogIntentCodec.text(out,part,512);
                out.writeLong(name.authorizationRevision());SourceCatalogIntentCodec.text(out,name.catalogIncarnation(),512);
                out.writeLong(name.catalogRevision());SourceCatalogIntentCodec.text(out,index,256);out.writeLong(version);
            }));
        }
        public String statementSha256() {
            return HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(
                    SourceCatalogIntentCodec.ascii("PANGROVA-META-LANCE-OSS-BTREE-ORIGINAL-LOGICAL-DDL-V1\0"),canonical().toByteArray()));
        }
    }
    public Logical logical(){return new Logical(owner,acceptance,name,index,version);}
    void requireOriginal(LanceDeclarationClient.Observed h,List<ExactReceipt> files,ByteString commitment) {
        var parent=h.parent().orElseThrow();
        if (!h.physicalId().equals(source.tableId()) || !h.uri().equals(source.datasetUri()) || !h.storageScope().equals(source.exactStorageScopeSha256())
                || h.generation()!=source.generation() || h.version()!=version || h.revision()!=version+1
                || h.rows()<=0 || !parent.fingerprint().equals(originalFingerprint) || files.isEmpty() || files.size()>256
                || parent.manifest().revision().provider()!=org.pangrova.common.enums.StorageType.OSS || commitment.size()!=32) {
            throw SourceAuthorityChecks.invalid("Changed original OSS BTree source");
        }
        var scope=new CatalogObjectMembership.Scope(h.storageScope(),h.uri());
        var required=files.stream().map(x->new CatalogObjectMembership.Required(x.uri(),x.revision().sizeBytes())).iterator();
        var actual=CatalogObjectMembership.verifyExact(scope,required,files.iterator()).digest(scope);
        if (!actual.equals(HexFormat.of().formatHex(commitment.toByteArray()))) {
            throw SourceAuthorityChecks.invalid("Incomplete original OSS BTree source members");
        }
    }
}
