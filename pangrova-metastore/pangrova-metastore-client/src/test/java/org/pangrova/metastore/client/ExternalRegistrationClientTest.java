package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.ExternalRegistrationClient.Assembly;
import org.pangrova.metastore.client.ExternalRegistrationClient.Intent;
import org.pangrova.metastore.client.ExternalRegistrationClient.Registration;
import org.pangrova.metastore.client.ExternalRegistrationClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.protocol.meta.v1.ExternalRegistrationObservation;
import org.pangrova.protocol.meta.v1.FileRegistryCut;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExternalRegistrationClientTest {
    private static final Scope SCOPE = new Scope("alice", 5, "tenant", "lake", "deployment", 4, "raw", "orders");
    private static final DdlOwner OWNER = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
            Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "01".repeat(32), 1);
    private static final Instant END = Instant.ofEpochSecond(99);

    private static ByteString fill(int length, int value) {
        byte[] data = new byte[length];
        Arrays.fill(data, (byte) value);
        return ByteString.copyFrom(data);
    }

    private static Registration registration(int length) {
        return new Registration(UUID.fromString("06060606-0606-0606-0606-060606060606"),
                new ExternalSnapshot("tenant", "s3://bucket/orders", 7, "_versions/7.manifest",
                        fill(32, 3), fill(32, 4)), fill(length, 8));
    }

    @Test
    void statementDigestMatchesRustAndSeparatesRetirement() {
        var value = registration(3);
        var first = new Intent(OWNER, "02".repeat(32), SCOPE, value, true);
        assertEquals("3a45919ac435111a6f7af73e904a711faa4d4d30e821141d6b9f013d269c8f4a",
                first.statementSha256());
        assertEquals("ec811a81e1be5ba8361d9309053f82175c343efe85468b9087444b3a0adff2cd",
                HexFormat.of().formatHex(ExternalRegistrationClient.taskDigest(SCOPE, value)));
        var retirement = new Intent(OWNER, "02".repeat(32), SCOPE, value, false);
        assertNotEquals(first.statementSha256(), retirement.statementSha256());
        assertNotEquals(first.command(0, END).operationId(), retirement.command(0, END).operationId());
        var foreign = new Scope("alice", 5, "other", "lake", "deployment", 4, "raw", "orders");
        assertThrows(StatusRuntimeException.class, () -> new Intent(OWNER, "02".repeat(32), foreign, value, true));
    }

    private static Registration nativeSnapshot(String path, int length) {
        return new Registration(registration(3).id(), new ExternalSnapshot("tenant", "s3://bucket/orders",
                7, path, fill(32, 3), fill(32, 4)), fill(length, 8));
    }

    @Test
    void eachExternalSnapshotPinsItsSdkPathAndRustDigest() {
        var iceberg = nativeSnapshot("metadata/v1.metadata.json", 3);
        var paimon = nativeSnapshot("snapshot/snapshot-7", 3);
        assertEquals("iceberg", iceberg.snapshot().registrationProvider());
        assertEquals("paimon", paimon.snapshot().registrationProvider());
        assertEquals("5953830218f17388bb71c8123f496c751fb5536ae527b0ad5eef6ac28e0dbcce",
                new Intent(OWNER, "02".repeat(32), SCOPE, iceberg, true).statementSha256());
        assertEquals("9ea9517423483d469b9d22bb40e57161c87e10ecc8e69be5fa9cfa4dc6ed8b27",
                new Intent(OWNER, "02".repeat(32), SCOPE, paimon, true).statementSha256());
        for (var value : java.util.List.of(iceberg, paimon)) {
            assertThrows(StatusRuntimeException.class, () -> ExternalRegistrationClient.taskDigest(SCOPE, value));
        }
        assertEquals("lance", nativeSnapshot("_versions/18446744073709551608.manifest", 3)
                .snapshot().registrationProvider());
    }

    @Test
    void registrationRefusesAliasesAndTransientObjects() {
        for (String path : java.util.List.of("snapshot/snapshot-07", "snapshot/snapshot-8",
                "branch/main/snapshot/snapshot-7", "snapshot/LATEST", "metadata/.metadata.json",
                "metadata/sub/v1.metadata.json", "metadata/../v1.metadata.json", "v1.metadata.json",
                "metadata/%2Fv1.metadata.json", "metadata/v1.metadata.json?key", "_versions/8.manifest")) {
            assertThrows(IllegalArgumentException.class, () -> nativeSnapshot(path, 3), path);
        }
        for (String root : java.util.List.of("file:///dir", "s3://bucket/f/", "oss://bucket/..", "s3://bucket/%20")) {
            var original = new ExternalSnapshot("tenant", root, 7, "snapshot/snapshot-7", fill(32, 3), fill(32, 4));
            assertThrows(IllegalArgumentException.class, original::registrationProvider, root);
        }
    }

    @Test
    void assemblyRequiresAllPagesAtTheOriginalRevisionAndDigest() {
        verifyAssembly(registration(32769));
        verifyAssembly(nativeSnapshot("metadata/v1.metadata.json", 32769));
        verifyAssembly(nativeSnapshot("snapshot/snapshot-7", 32769));
    }

    private static void verifyAssembly(Registration value) {
        var write = new Intent(OWNER, "02".repeat(32), SCOPE, value, true);
        var first = write.command(0, END);
        assertNotEquals(first.operationId(), write.command(1, END).operationId());
        assertEquals(first, write.command(0, END));
        var body = first.canonicalOriginalBody();
        int fixed = SourceCatalogIntentCodec.encode(out -> {
            SourceCatalogIntentCodec.writeOwner(out, OWNER);
            out.write(new byte[32]);
            out.writeLong(SCOPE.authorizationRevision());
            SourceCatalogIntentCodec.text(out, SCOPE.principal(), 1024);
        }).length;
        int pageStart = body.size() - (16 + 2 + 2 + 32768 + 32);
        var item = ExternalRegistrationObservation.newBuilder()
                .setCut(FileRegistryCut.newBuilder().setApplied(RaftLogId.newBuilder().setIndex(89)))
                .setCanonicalOriginal(body.substring(fixed, pageStart - 1)).setCommittedRevision(88)
                .setPage(value.evidence().substring(0, 32768)).setNextPageSha256(body.substring(body.size() - 32));
        var assembly = new Assembly(SCOPE);
        assembly.append(item.build(), 0);
        assertThrows(StatusRuntimeException.class, assembly::result);
        item.setPage(value.evidence().substring(32768)).setNextPageSha256(fill(32, 0));
        assertThrows(StatusRuntimeException.class,
                () -> assembly.append(item.clone().setCommittedRevision(89).build(), 1));
        assertThrows(StatusRuntimeException.class, () -> assembly.append(item.clone().setPage(fill(1, 3)).build(), 1));
        assembly.append(item.build(), 1);
        assertEquals(value, assembly.result());
    }
}
