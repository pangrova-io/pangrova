package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogRouting;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Operator-provision one first catalog revision. Its real provider is in the parent test JVM. */
record LivePaimonFirstOccupant(String tenant, String principal, String catalog, String incarnation, String namespace,
        String table, String schemaFingerprint, String statement, String descriptorFingerprint, int storageRevision,
        CatalogRouting s3, CatalogRouting oss, CatalogRouting other, TransferTarget target, Optional<PrivateRequest> privateCreateRequest, List<Extra> extra) {
    record PrivateRequest(String createDigest, java.util.UUID writer, String writeDigest, org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor successor, List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets) { PrivateRequest { datasets=List.copyOf(datasets); } }
    record Extra(String schema, String table, String fingerprint) {}
    static LivePaimonFirstOccupant read(DataInputStream in, String tenant, String actor) throws IOException {
        String name = in.readUTF(), inc = in.readUTF(), schema = in.readUTF(), table = in.readUTF();
        String fingerprint = in.readUTF(), statement = in.readUTF(), config = in.readUTF();
        int count = in.readUnsignedByte();
        if (count > 1) throw new IOException("Too many Paimon first-occupant roles");
        var extra = new java.util.ArrayList<Extra>();
        if (count != 0) {
            var other = new Extra(in.readUTF(), in.readUTF(), in.readUTF());
            if (other.schema().equals(schema) && other.table().equals(table)) throw new IOException("Duplicate Paimon first occupant");
            extra.add(other);
        }
        Optional<PrivateRequest> privateCreate = Optional.empty();
        if (in.readBoolean()) {
            String create = in.readUTF(); var writer = java.util.UUID.fromString(in.readUTF()); String insert = in.readUTF();
            int header=in.readUnsignedByte(),grantCount=header & 0x7f;
            var next=(header&0x80)==0?null:new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor(java.util.UUID.fromString(in.readUTF()),in.readUTF()); if(grantCount>2)throw new IOException("Unbounded Dataset grants");
            var datasets=new java.util.ArrayList<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset>();
            for(int i=0;i<grantCount;i++) datasets.add(new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset(
                    new org.pangrova.metastore.client.TrainingDatasetClient.Key(in.readUTF(), in.readUTF(), in.readUTF(), in.readUTF(), in.readLong()),
                    in.readUTF(), java.util.UUID.fromString(in.readUTF()), in.readUTF(), in.readLong()));
            privateCreate = Optional.of(new PrivateRequest(create,writer,insert,next,datasets));
        }
        int revision = in.readInt();
        var s3 = CatalogRouting.valueOf(in.readUTF());
        var oss = CatalogRouting.valueOf(in.readUTF());
        var other = CatalogRouting.valueOf(in.readUTF());
        var target = new TransferTarget(StorageType.S3, in.readUTF(), in.readUTF(), in.readLong(), in.readUTF());
        target.requireLimit(65536);
        return new LivePaimonFirstOccupant(tenant, actor, name, inc, schema, table, fingerprint, statement, config,
                revision, s3, oss, other, target, privateCreate, List.copyOf(extra));
    }

    SourceBootstrapCodec.Row policy() {
        return SourceBootstrapCodec.aclPaimonRead(tenant, catalog, namespace, table, incarnation, 1, schemaFingerprint,
                new SourceBootstrapCodec.ReadSubject(principal, 1, List.of("spec_process_operator")));
    }

    CatalogDraft draft() {
        var contract = new CatalogCellVerifier.CatalogStorageContract("paimon", storageRevision, s3, oss, other);
        var projection = new CatalogProjection(catalog, "paimon", incarnation, CatalogCellVerifier.CatalogType.CONNECTOR,
                CatalogCellVerifier.CatalogState.ACTIVE, privateCreateRequest.isPresent() ? CatalogCellVerifier.CatalogUse.PRIVATE_RETAINED_METADATA : CatalogCellVerifier.CatalogUse.SERVING, 1, List.of(tenant),
                Optional.of(contract), Optional.of(new CatalogCellVerifier.NativeFormatOwner(true, ByteString.copyFromUtf8(incarnation))));
        return new CatalogDraft(projection, target, descriptorFingerprint);
    }

    List<SourceBootstrapCodec.Row> policies() {
        var read = policy();
        var actor = new SourceBootstrapCodec.ReadSubject(principal, 1, List.of("spec_process_operator"));
        if (privateCreateRequest.isEmpty()) {
            var result = new java.util.ArrayList<SourceBootstrapCodec.Row>();
            result.add(read);
            for (var member : extra) result.add(SourceBootstrapCodec.aclPaimonRead(tenant, catalog,
                    member.schema(), member.table(), incarnation, 1, member.fingerprint(), actor));
            return List.copyOf(result);
        }
        if (!extra.isEmpty()) throw new IllegalArgumentException("Private Paimon qualification is singleton");
        return List.of(read, SourceBootstrapCodec.aclPrivatePaimonCatalog(tenant, draft(), actor),
                SourceBootstrapCodec.aclPrivatePaimonCreate(tenant, catalog, namespace, table, incarnation, 1,
                        privateCreateRequest.orElseThrow().createDigest(), schemaFingerprint, privateCreateRequest.orElseThrow().writer(),
                        privateCreateRequest.orElseThrow().writeDigest(), actor, privateCreateRequest.orElseThrow().datasets(), Optional.ofNullable(privateCreateRequest.orElseThrow().successor())));
    }

    LiveFirstCatalogInstallation installation() {
        return new LiveFirstCatalogInstallation(tenant, principal, statement, draft());
    }
}
