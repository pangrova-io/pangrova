package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CommitTable;
import org.pangrova.metastore.client.QualityRuleAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.AlterNamespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateNamespace;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class ManagedIcebergCatalogIntentCodecTest {
    @Test
    void unicodeNamespaceMatchesRustIntentDigestAndRejectsLossyInput() {
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, new CreateNamespace("雪🌱", Map.of("owner", "数据")));
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent,
                ByteString.copyFromUtf8("catalog-operation"), Instant.ofEpochSecond(15));
        assertEquals("ec41a7311a16756ea17fcf077fabcbfc116aec67f7cba211116a52c69e5fde5e",
                HexFormat.of().formatHex(encoded.intentSha256().toByteArray()));
        String limit = "🌱".repeat(64);
        assertEquals(limit, new CreateNamespace(limit, Map.of()).namespace());
        for (String name : List.of(limit + "a", "*", "\u3000", "\uD800", "a\uDC00", "z\0", "a\u007f")) {
            assertThrows(IllegalArgumentException.class, () -> new CreateNamespace(name, Map.of()));
        }
    }

    @Test
    void namespacePropertiesUseAggregateUtf8BytesBeforeSubmissionAndAfterRead() {
        Map<String, String> values = new HashMap<>();
        for (int i = 0; i < 16; i++) values.put("k" + (i + 10), "雪".repeat(340) + "x");
        assertEquals(values, new CreateNamespace("raw", values).properties());
        assertEquals(values, new ManagedIcebergCatalogAuthorityClient.Namespace("raw", values, 1).properties());
        values.put("k10", "雪".repeat(340) + "xx");
        assertThrows(IllegalArgumentException.class, () -> new CreateNamespace("raw", values));
        assertThrows(IllegalArgumentException.class,
                () -> new ManagedIcebergCatalogAuthorityClient.Namespace("raw", values, 1));
    }

    @Test
    void namespaceActionsValidateAndKeepTheExactPropertySnapshot() {
        var input = new HashMap<>(Map.of("owner", "one"));
        var removals = new ArrayList<>(List.of("obsolete"));
        var create = new CreateNamespace("lake", input);
        var alter = new AlterNamespace("lake", 1, input, removals);
        input.put("owner", "two");
        removals.clear();
        assertEquals(Map.of("owner", "one"), create.properties());
        assertEquals(create.properties(), alter.updates());
        assertEquals(List.of("obsolete"), alter.removals());
        assertThrows(UnsupportedOperationException.class, () -> create.properties().clear());
        assertThrows(UnsupportedOperationException.class, () -> alter.updates().clear());
        assertThrows(UnsupportedOperationException.class, () -> alter.removals().clear());

        var changing = new ArrayList<>(List.of("obsolete")) {
            @Override
            public Object[] toArray() {
                set(0, "x".repeat(257));
                return super.toArray();
            }
        };
        assertThrows(IllegalArgumentException.class, () -> new AlterNamespace("lake", 1, input, changing));
    }

    @Test
    void guardedCommitMatchesRustAndCannotChangeOwnerOrTarget() {
        var uuid = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "03".repeat(32), 1);
        var scope = new Scope("tenant-a", "alice", 5, "lake", "inc", "raw", "events", uuid);
        var original = new WriteQualityRules.Original(owner, "04".repeat(32), scope, 2, 7, "06".repeat(32));
        var proof = new WriteQualityRules.Proof("09".repeat(32), 10, "0b".repeat(32), "0c".repeat(32));
        var permit = Optional.of(new WriteQualityRules.Permit(original, 8, Optional.of(proof)));
        var action = new CommitTable("raw", "events", uuid, 7, "s3://bucket/v1", 3, "s3://bucket/v2", permit);
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, action);
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent,
                ByteString.copyFromUtf8("catalog-operation"), Instant.ofEpochSecond(15));
        assertEquals("ee097d9be212519f9ee986c164ae52670f4c38724aa35c70ddae70c24f70e5f2",
                HexFormat.of().formatHex(encoded.intentSha256().toByteArray()));
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.Intent(
                "03".repeat(32), "tenant-a", "bob", "lake", "inc", 2, action));
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.Intent(
                "03".repeat(32), "tenant-a", "alice", "lake", "inc", 3, action));
    }

    @Test
    void columnTagMatchesTheRustFieldAndRevisionBoundIntent() {
        var id = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var change = new ManagedIcebergCatalogIntentCodec.ColumnTag("raw", "events", id, 3,
                "file:///warehouse/lake/raw/events/metadata/00001.json", 4, 0, 3,
                "email", "pii_type", Optional.of("PII_EMAIL"));
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, change);
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent,
                ByteString.copyFromUtf8("catalog-operation"), Instant.ofEpochSecond(15));
        assertEquals("32965a7d745bad41238b74f0a86f09ea1382f0358088c77db90f0c10ef99099f",
                HexFormat.of().formatHex(encoded.intentSha256().toByteArray()));
    }

    @Test
    void originalCreateCannotReuseTheStatementOrReceiptForAnotherExecutionOrOwner() {
        var operation = ByteString.copyFromUtf8("original-create");
        var deadline = Instant.ofEpochSecond(50);
        var original = admittedCreate("query", "process", 3);
        var committed = ManagedIcebergCatalogIntentCodec.original(original, operation, deadline);
        for (var other : List.of(admittedCreate("foreign", "process", 3),
                admittedCreate("query", "replacement", 3), admittedCreate("query", "process", 4))) {
            assertNotEquals(ManagedIcebergCatalogIntentCodec.ddlStatementSha256(original),
                    ManagedIcebergCatalogIntentCodec.ddlStatementSha256(other));
            assertNotEquals(committed.intentSha256(),
                    ManagedIcebergCatalogIntentCodec.original(other, operation, deadline).intentSha256());
        }
    }

    private static ManagedIcebergCatalogIntentCodec.Intent admittedCreate(String query, String process, long fence) {
        var certificate = "03".repeat(32);
        var owner = new DdlOwner(new ExecutionAnchor(query, "coordinator", process, fence,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), certificate, 1);
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 5, Optional.empty());
        var table = new ManagedIcebergCatalogIntentCodec.CreateTable("raw", "events",
                UUID.fromString("07070707-0707-0707-0707-070707070707"), "s3://bucket/table",
                "s3://bucket/table/metadata/initial.metadata.json", 2, Optional.of(permit));
        return new ManagedIcebergCatalogIntentCodec.Intent(certificate, "tenant-a", "alice", "lake", "inc", 2, table);
    }

    @Test
    void originalCreateMatchesRustAndRejectsDifferentCoordinator() {
        var uuid = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "03".repeat(32), 1);
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 5, Optional.empty());
        var action = new ManagedIcebergCatalogIntentCodec.CreateTable("raw", "events", uuid, "s3://bucket/table",
                "s3://bucket/v1", 2, Optional.of(permit));
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, action);
        assertEquals("cfe48ef47d587a1d828e63ca8ff932e1dc8dbfe30805901d363f5b055c98f395",
                ManagedIcebergCatalogIntentCodec.ddlStatementSha256(intent));
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.Intent(
                "06".repeat(32), "tenant-a", "alice", "lake", "inc", 2, action));
        assertThrows(IllegalArgumentException.class, () ->
                new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 0, Optional.empty()));
    }

    @Test
    void generatedAppendBindsTheExactParentAndDoesNotMixWithCdc() {
        var uuid = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "03".repeat(32), 1);
        var scope = new Scope("tenant-a", "alice", 5, "lake", "inc", "raw", "events", uuid);
        var original = new WriteQualityRules.Original(owner, "04".repeat(32), scope, 2, 7, "06".repeat(32));
        var proof = new WriteQualityRules.Proof("09".repeat(32), 10, "0b".repeat(32), "0c".repeat(32));
        var permit = Optional.of(new WriteQualityRules.Permit(original, 8, Optional.of(proof)));
        var model = new ManagedIcebergCatalogIntentCodec.PinnedModelRevision("vec",
                UUID.fromString("06060606-0606-0606-0606-060606060606"), 4, 384, "09".repeat(32));
        var columns = new ManagedIcebergCatalogIntentCodec.GeneratedColumns("08".repeat(32), List.of(model));
        var head = new ManagedIcebergCatalogIntentCodec.GeneratedHead(columns,
                new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                        "12".repeat(32), "table/metadata/v2", "version-2", 97),
                "13".repeat(32), java.util.OptionalLong.of(7), 1);
        var append = Optional.of(new ManagedIcebergCatalogIntentCodec.GeneratedAppend(
                "14".repeat(32), "15".repeat(32), head));
        String base = "s3://bucket/table/metadata/v1";
        String next = "s3://bucket/table/metadata/v2";
        var action = new CommitTable("raw", "events", uuid, 7, base, 2, next, permit, Optional.empty(), append);
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, action);
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent,
                ByteString.copyFromUtf8("catalog-operation"), Instant.ofEpochSecond(15));
        assertEquals("bf2e9bd73d077393fbfe4b2d986ab2a01888c1fc15deb3eaecf9d1f3c25625bd",
                HexFormat.of().formatHex(encoded.intentSha256().toByteArray()));
        assertThrows(IllegalArgumentException.class, () -> new CommitTable("raw", "events", uuid, 7, base, 2, next,
                Optional.empty(), Optional.empty(), append));
        var cdc = new ManagedIcebergCatalogIntentCodec.StreamCommit(1, 2, ByteString.copyFromUtf8("cdc"));
        assertThrows(IllegalArgumentException.class, () -> new CommitTable("raw", "events", uuid, 7, base, 2, next,
                permit, Optional.of(cdc), append));
    }

    @Test
    void generatedCreateBindsTheSameModelAndDeclarationAsRust() {
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "03".repeat(32), 1);
        var model = new ManagedIcebergCatalogIntentCodec.PinnedModelRevision("vec",
                UUID.fromString("06060606-0606-0606-0606-060606060606"), 4, 384, "09".repeat(32));
        var generated = new ManagedIcebergCatalogIntentCodec.GeneratedColumns("08".repeat(32), List.of(model));
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 5,
                Optional.of(new ManagedIcebergCatalogIntentCodec.GeneratedHead(generated,
                        new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.S3,
                                "12".repeat(32), "table/metadata/v1", "version-1", 79),
                        "13".repeat(32), java.util.OptionalLong.empty(), 0)));
        var action = new ManagedIcebergCatalogIntentCodec.CreateTable("raw", "events",
                UUID.fromString("07070707-0707-0707-0707-070707070707"), "s3://bucket/table", "s3://bucket/table/metadata/v1",
                2, Optional.of(permit));
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, action);
        assertEquals("b9e5318847105b7549808170773f20066b240b622385d358584361662bc4d160",
                ManagedIcebergCatalogIntentCodec.ddlStatementSha256(intent));
        assertThrows(IllegalArgumentException.class, () ->
                new ManagedIcebergCatalogIntentCodec.GeneratedColumns("08".repeat(32), List.of(model, model)));
    }

    @Test
    void lifecycleIntentsMatchRustAndSeparateOwnerlessOperations() {
        var admitted = admittedCreate("run", "process", 3);
        var proof = Optional.of(ManagedIcebergCatalogIntentCodec.ddlPermit(admitted));
        var uuid = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var schema = new CreateNamespace("raw", Map.of("owner", "data"), proof);
        assertEquals("d860d184db598fd6dacdb0f4948cd0c68bde348110a72a98afcb5cec54bf3417", lifecycleHash(schema));
        assertThrows(IllegalArgumentException.class, () -> lifecycleHash(new CreateNamespace("raw", Map.of())));
        var rename = new ManagedIcebergCatalogIntentCodec.RenameTable("raw", "events", uuid,
                7, "s3://bucket/v1", "clean", "clicks", proof);
        var drop = new ManagedIcebergCatalogIntentCodec.DropTable("raw", "events", uuid,
                7, "s3://bucket/v1", proof);
        var direct = new ManagedIcebergCatalogIntentCodec.DropTable("raw", "events", uuid,
                7, "s3://bucket/v1");
        assertEquals("5b79fde67ed74d142dded87a985ed615c685d55829c55900b920b0f02b72e49e", lifecycleHash(rename));
        assertEquals("244bb6bb6475ef89d75eda450a7a284ba7b164db2180103abe5a17562371a2c6", lifecycleHash(drop));
        assertThrows(IllegalArgumentException.class, () -> lifecycleHash(direct));
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.Intent(
                "08".repeat(32), "tenant-a", "alice", "lake", "inc", 2, rename));
    }

    @Test
    void ordinaryEmptyIcebergCreateBindsOriginalWithoutGrantingASnapshotOrGeneratedPolicy() {
        var owner = new DdlOwner(new ExecutionAnchor("run", "coordinator", "process", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "03".repeat(32), 1);
        var object = new org.pangrova.metastore.api.ImmutableRootRef.ObjectRef(
                new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                        "12".repeat(32), "table/metadata/v1", "version-1", 79), "13".repeat(32));
        var original = new ManagedIcebergCatalogIntentCodec.OrdinaryInitial(object, Map.of(1, "id", 2, "data"));
        var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, "04".repeat(32), 5,
                Optional.empty(), Optional.of(original));
        var uuid = UUID.fromString("07070707-0707-0707-0707-070707070707");
        var create = new ManagedIcebergCatalogIntentCodec.CreateTable("raw", "events", uuid,
                "oss://bucket/table", "oss://bucket/table/metadata/v1", 2, Optional.of(permit));
        org.junit.jupiter.api.Assertions.assertFalse(lifecycleHash(create).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.CreateTable(
                "raw", "events", uuid, "oss://sibling/table", "oss://bucket/table/metadata/v1", 2, Optional.of(permit)));
        assertThrows(IllegalArgumentException.class, () -> new ManagedIcebergCatalogIntentCodec.CreateTable(
                "raw", "events", uuid, "s3://bucket/table", "s3://bucket/table/metadata/v1", 2, Optional.of(permit)));
        assertThrows(IllegalArgumentException.class,
                () -> new ManagedIcebergCatalogIntentCodec.CreateNamespace("raw", Map.of(), Optional.of(permit)));
        assertThrows(IllegalArgumentException.class,
                () -> new ManagedIcebergCatalogIntentCodec.OrdinaryInitial(object, Map.of(1, "id", 2, "id")));
    }

    private static String lifecycleHash(ManagedIcebergCatalogIntentCodec.Action action) {
        return ManagedIcebergCatalogIntentCodec.ddlStatementSha256(new ManagedIcebergCatalogIntentCodec.Intent(
                "03".repeat(32), "tenant-a", "alice", "lake", "inc", 2, action));
    }
}
