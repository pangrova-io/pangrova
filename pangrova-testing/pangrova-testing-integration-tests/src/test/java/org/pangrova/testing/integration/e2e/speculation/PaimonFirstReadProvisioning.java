package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Explicit operator-side first-occupant grant; never supplied to ordinary runtime CREATE CATALOG. */
record PaimonFirstReadProvisioning(PaimonQualificationCatalog input, CatalogDescriptor catalog,
        String schema, String table, String nativeFingerprint) {
    static PaimonFirstReadProvisioning forStatement(PaimonQualificationCatalog input, String createTable) {
        var statement = new AntlrSqlParser().parse(createTable);
        if (!(statement instanceof CreateTableStatement create) || create.tableName().parts().size() != 3
                || !create.tableName().parts().get(0).equals(input.name())) {
            throw new IllegalArgumentException("The exact foreground DDL is required for the first-occupant grant");
        }
        var name = new SchemaTableName(create.tableName().parts().get(1), create.tableName().parts().get(2));
        var definition = TableDeclarationCompiler.compile(name, create);
        String root = input.properties().get("warehouse");
        if (!root.startsWith("s3://")) throw new IllegalArgumentException("This provisioned source is S3 only");
        var fingerprint = new PaimonSdkCatalogFormat().initialSchema(definition, root + "/"
                + name.schema() + "/" + name.table()).fingerprint();
        var catalog = new CatalogDescriptor(input.name(), CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                input.properties(), "", Set.of(ProcessSecurityAuthority.TENANT), UUID.randomUUID().toString(), 1,
                CatalogDeploymentUse.SERVING, new PaimonConnectorFactory().storageContract());
        return new PaimonFirstReadProvisioning(input, catalog, name.schema(), name.table(), fingerprint);
    }

    /** Transfer callbacks execute after the independent Meta peer has actually entered its provider operation. */
    void install(ObjectLocation config, IndependentStageStorage storage, DataInputStream in, DataOutputStream out,
            Process child) throws Exception {
        var bytes = CatalogInstallationFixtures.encode(catalog);
        String digest = Sha256Digests.sha256Hex(bytes);
        String path = Sha256Digests.sha256Hex(catalog.name()) + "/" + Sha256Digests.sha256Hex(catalog.incarnationId())
                + "/1/" + digest + ".json";
        try (var trust = storage.trustSdkInIsolatedJvm(); var transport = ObjectStoreProviders.openExplicit(config.profile())) {
            var accessor = transport.accessor(config.profile());
            var original = ReservedObjectTransfer.preflight(accessor, config, path, bytes.length, digest);
            var target = new TransferTarget(original.target(), original.sha256());
            for (var text : List.of(catalog.name(), catalog.incarnationId(), schema, table, nativeFingerprint,
                    input.sql(), HexFormat.of().formatHex(CatalogDeploymentFingerprint.checksum(catalog.sourceDeclaration())
                            .getDigest().toByteArray()))) out.writeUTF(text);
            var contract = catalog.storageContract();
            out.writeInt(contract.revision());
            for (var route : List.of(WarehouseRoute.S3, WarehouseRoute.OSS, WarehouseRoute.OTHER)) {
                out.writeUTF(contract.routes().get(route).name());
            }
            out.writeUTF(target.scopeSha256());
            out.writeUTF(target.objectKey());
            out.writeLong(target.sizeBytes());
            out.writeUTF(digest);
            out.flush();
            expect(in, child, 101);
            if (!target.scopeSha256().equals(in.readUTF()) || !target.objectKey().equals(in.readUTF())
                    || !digest.equals(in.readUTF()) || target.sizeBytes() != in.readLong()) {
                throw new IOException("Reserved transfer differs from the original operator descriptor");
            }
            var actual = ReservedObjectTransfer.putOriginal(accessor, config, path, target.target(),
                    new ByteArrayInputStream(bytes), "application/json", Duration.ofSeconds(10));
            out.writeUTF(actual.versionId());
            out.flush();
            expect(in, child, 102);
            if (!actual.versionId().equals(in.readUTF())) throw new IOException("Original provider version changed");
            try (var object = accessor.openRevisionRange(config, actual, 0, actual.sizeBytes(), Duration.ofSeconds(10))) {
                var read = object.readNBytes(bytes.length + 1);
                if (!Arrays.equals(bytes, read)) throw new IOException("Original descriptor readback changed");
                out.writeUTF(Sha256Digests.sha256Hex(read));
                out.flush();
            }
            expect(in, child, 103);
        }
    }

    private static void expect(DataInputStream in, Process child, int step) throws Exception {
        long start = System.nanoTime();
        while (in.available() == 0) {
            if (child.waitFor(20, TimeUnit.MILLISECONDS) || System.nanoTime() - start > Duration.ofMinutes(3).toNanos()) {
                throw new IOException("Independent Meta provisioning did not reach provider step " + step);
            }
        }
        if (in.readUnsignedByte() != step) throw new IOException("Out-of-order Meta provisioning receipt");
    }
}
