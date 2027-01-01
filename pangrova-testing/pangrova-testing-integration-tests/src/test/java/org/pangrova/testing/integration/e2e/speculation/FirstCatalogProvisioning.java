package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.TransferTarget;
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
import java.util.concurrent.TimeUnit;

/** Publish a first catalog after its exact subject and first-occupant grants are frozen. */
final class FirstCatalogProvisioning {
    private FirstCatalogProvisioning() {}

    @FunctionalInterface
    interface WriteGrants {
        void send(String descriptorFingerprint) throws IOException;
    }

    static void install(CatalogDescriptor catalog, ObjectLocation config, IndependentStageStorage storage,
            DataInputStream in, DataOutputStream out, Process child, WriteGrants grants) throws Exception {
        var bytes = CatalogInstallationFixtures.encode(catalog);
        String digest = Sha256Digests.sha256Hex(bytes);
        String path = Sha256Digests.sha256Hex(catalog.name()) + "/" + Sha256Digests.sha256Hex(catalog.incarnationId())
                + "/1/" + digest + ".json";
        try (var trust = storage.trustSdkInIsolatedJvm(); var transport = ObjectStoreProviders.openExplicit(config.profile())) {
            var accessor = transport.accessor(config.profile());
            var original = ReservedObjectTransfer.preflight(accessor, config, path, bytes.length, digest);
            var target = new TransferTarget(original.target(), original.sha256());
            grants.send(HexFormat.of().formatHex(CatalogDeploymentFingerprint.checksum(catalog.sourceDeclaration())
                    .getDigest().toByteArray()));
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
