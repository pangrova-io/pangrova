package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceBootstrapCodec.SourcePolicy;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.pangrova.metastore.client.RustMetaServerWorkerRegistryWatchInteropTest.rawPublic;
import static org.pangrova.metastore.client.RustMetaServerWorkerRegistryWatchInteropTest.sign;

/** Test-only role evidence for the imported Lance source and the registered Worker's actual inventory. */
final class LiveLanceSourceQualification {
    private static final int MAX_BYTES = 64 * 1024;
    private static final HexFormat HEX = HexFormat.of();
    private static final SourceIdentity SOURCE = new SourceIdentity("tenant", "lake", "raw", "events",
            "source-one", "s3://bucket/events", "catalog-inc", 1, 2, "07".repeat(32));
    private static final String SCHEMA = "0c".repeat(32);
    private static final String NATIVE_ACCEPTANCE = "12".repeat(32);
    private static final String FRAME_ACCEPTANCE = "13".repeat(32);

    private LiveLanceSourceQualification() {}

    static void install(MetaClient admin, MetaRoute route, SourcePolicy policy, KeyPair signer,
            byte[] adminCertificate, long adminRevision, byte[] inventorySha256) throws Exception {
        assertEquals(32, inventorySha256.length);
        assertEquals(32, adminCertificate.length);
        var pin = Sha256Digests.sha256().digest(rawPublic(signer));
        assertArrayEquals(policy.nativeReleaseSignerSha256(), pin);
        assertArrayEquals(policy.frameProviderSignerSha256(), pin);
        var stable = stableScope();
        var payload = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(payload)) {
            out.writeByte(1);
            out.writeUTF(SOURCE.tenant());
            out.writeUTF(SOURCE.catalog());
            out.writeUTF(SOURCE.schema());
            out.writeUTF(SOURCE.table());
            out.writeUTF(SOURCE.tableId());
            out.writeUTF(SOURCE.datasetUri());
            out.writeUTF(SOURCE.deploymentIncarnation());
            out.writeLong(SOURCE.generation());
            out.writeLong(SOURCE.deploymentRevision());
            out.write(HEX.parseHex(SOURCE.exactStorageScopeSha256()));
            out.write(HEX.parseHex(SCHEMA));
            out.write(policy.commitment());
            out.write(adminCertificate);
            out.writeLong(adminRevision);
            appendRole(out, signer, inventorySha256, "LANCE_BLOB_EXTENT_PACK", NATIVE_ACCEPTANCE,
                    "LANCE:S3:BLOB_EXTENT_ABI49_V1:" + HEX.formatHex(stable));
            appendRole(out, signer, inventorySha256, "META_SOURCE_FRAME_PROVIDER", FRAME_ACCEPTANCE,
                    "META_SOURCE_FRAME_V17:" + HEX.formatHex(stable) + ":"
                            + HEX.formatHex(policy.frame().commitment()));
            out.writeByte(1);
        }
        var deadline = Instant.now().plusSeconds(10);
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
        var operation = ByteString.copyFromUtf8("qualify-live-lance-source");
        var intent = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_QUALIFY_VALUE,
                operation, payload.toByteArray(), deadline);
        var original = SourceAuthorityChecks.original(MetaWireCodec.encodeRoute(route), operation,
                intent.intentSha256(), deadline).setQualify(intent.envelope()).build();
        var response = MetaClient.unary(admin.channel(), SourceAuthorityChecks.mutationMethod(MAX_BYTES),
                original, MAX_BYTES, workflow);
        assertTrue(response.hasReceipt(), response::toString);
        var receipt = response.getReceipt();
        SourceAuthorityChecks.requireReceipt(original, receipt);
        assertTrue(receipt.hasQualified());
        var qualified = receipt.getQualified();
        assertEquals(ByteString.copyFrom(stable), qualified.getStableScopeSha256());
        assertEquals(ByteString.copyFrom(HEX.parseHex(NATIVE_ACCEPTANCE)), qualified.getNativeAcceptanceSha256());
        assertEquals(ByteString.copyFrom(HEX.parseHex(FRAME_ACCEPTANCE)), qualified.getFrameAuthoritySha256());
        var statusDeadline = SourceAuthorityChecks.statusDeadline(deadline, workflow);
        var status = ResolveSourceAuthorityRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline))
                .build();
        var resolved = MetaClient.unary(admin.channel(), SourceAuthorityChecks.resolutionMethod(MAX_BYTES),
                status, MAX_BYTES, workflow);
        assertTrue(resolved.hasReceipt(), resolved::toString);
        assertEquals(receipt, resolved.getReceipt());
    }

    private static void appendRole(DataOutputStream out, KeyPair signer, byte[] inventorySha256,
            String role, String acceptance, String cohort) throws Exception {
        var buffer = new ByteArrayOutputStream();
        try (var body = new DataOutputStream(buffer)) {
            for (String field : new String[]{"pangrova-independent-role-acceptance-v1", role,
                    "e".repeat(40), "fixture", "osx-aarch_64", "49", "1", "01".repeat(32),
                    "02".repeat(32), "03".repeat(32), HEX.formatHex(inventorySha256), "fixture-role", acceptance}) {
                body.writeUTF(field);
            }
            body.writeInt(1);
            body.writeUTF(cohort);
        }
        var bytes = buffer.toByteArray();
        out.write(rawPublic(signer));
        out.writeShort(bytes.length);
        out.write(bytes);
        out.write(sign(signer.getPrivate(), bytes));
    }

    private static byte[] stableScope() throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.writeBytes("pangrova.lance.managed-blob.stable-source.v1\0");
            appendText(out, SOURCE.catalog());
            appendText(out, SOURCE.deploymentIncarnation());
            out.writeLong(SOURCE.deploymentRevision());
            appendText(out, SOURCE.tenant());
            appendText(out, SOURCE.tableId());
            out.writeLong(SOURCE.generation());
            appendText(out, SOURCE.datasetUri());
            out.write(HEX.parseHex(SCHEMA));
            out.write(HEX.parseHex(SOURCE.exactStorageScopeSha256()));
        }
        return Sha256Digests.sha256().digest(buffer.toByteArray());
    }

    private static void appendText(DataOutputStream out, String value) throws IOException {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
