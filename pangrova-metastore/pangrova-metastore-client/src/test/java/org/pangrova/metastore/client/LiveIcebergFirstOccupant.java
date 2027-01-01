package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogRouting;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** The operator signs names and columns only. CREATE binds the UUID and native publication proves all members. */
record LiveIcebergFirstOccupant(LiveFirstCatalogInstallation installation, List<SourceBootstrapCodec.Row> policies) {
    static LiveIcebergFirstOccupant read(DataInputStream in, String tenant, String principal, List<String> catalogs,
            List<String> schemas) throws IOException {
        String catalog = in.readUTF(), incarnation = in.readUTF(), statement = in.readUTF(), config = in.readUTF();
        int tables = in.readUnsignedByte();
        if (!catalogs.contains(catalog) || !schemas.contains("default") || tables == 0 || tables > 16) {
            throw new IOException("Ordinary Iceberg policy is outside the operator's catalog and schema");
        }
        var actor = new SourceBootstrapCodec.ReadSubject(principal, 1, List.of("spec_process_operator"));
        var policies = new ArrayList<SourceBootstrapCodec.Row>();
        for (int index = 0; index < tables; index++) {
            String table = in.readUTF();
            int count = in.readUnsignedByte();
            if (count == 0 || count > 128) throw new IOException("Invalid ordinary Iceberg schema");
            var columns = new ArrayList<SourceBootstrapCodec.ReadColumn>();
            for (int field = 1; field <= count; field++) {
                columns.add(new SourceBootstrapCodec.ReadColumn(field, in.readUTF(), true, Optional.empty()));
            }
            policies.add(SourceBootstrapCodec.aclOrdinaryFirstWrite(tenant, catalog, "default", table,
                    incarnation, 1, actor, columns));
            policies.add(SourceBootstrapCodec.aclOrdinaryRead(tenant, catalog, "default", table,
                    incarnation, 1, actor, columns));
        }
        var contract = new CatalogCellVerifier.CatalogStorageContract("iceberg", in.readInt(),
                CatalogRouting.valueOf(in.readUTF()), CatalogRouting.valueOf(in.readUTF()), CatalogRouting.valueOf(in.readUTF()));
        var target = new TransferTarget(StorageType.S3, in.readUTF(), in.readUTF(), in.readLong(), in.readUTF());
        target.requireLimit(65536);
        var projection = new CatalogProjection(catalog, "iceberg", incarnation, CatalogCellVerifier.CatalogType.CONNECTOR,
                CatalogCellVerifier.CatalogState.ACTIVE, CatalogCellVerifier.CatalogUse.SERVING, 1, List.of(tenant),
                Optional.of(contract), Optional.of(new CatalogCellVerifier.NativeFormatOwner(true, ByteString.copyFromUtf8(incarnation))));
        var draft = new CatalogDraft(projection, target, config);
        return new LiveIcebergFirstOccupant(new LiveFirstCatalogInstallation(tenant, principal, statement, draft),
                List.copyOf(policies));
    }
}
