package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogRouting;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogState;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogStorageContract;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogUse;
import org.pangrova.metastore.client.CatalogCellVerifier.NativeFormatOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Ack;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogAction;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.ProviderActor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Reserve;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Save;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Start;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Verify;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Rust canonical source model five-action fixture, not a second Java decoder. */
class SourceCatalogIntentCodecTest {
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(SourceCatalogIntentCodecTest.class);
    private static final String SUBJECT = "21418c4b4503a56728622cb2abd5f72ab5c0adb1b0a3bdcbac773267e996abef";
    private static final String START_SHA = "dbe3c2f8819b61329c704aa27d23540e7098b0396a5059a5438f1bd54950aec9";
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);

    private record Golden(String name, int bytes, String bodySha, String operation, String digest) {}

    @Test
    void allFiveExactCanonicalOriginalSourceCatalogActions() {
        DraftIntent original = original();
        var draft = original.draft();
        var actor = new ProviderActor("19".repeat(32), 3);
        assertThat(SourceCatalogIntentCodec.startSha256(original, actor)).isEqualTo(START_SHA);
        var exact = new TransferObject(draft.target().target().acknowledged("exact-provider-version"),
                draft.target().contentSha256());
        List<CatalogAction> actions = List.of(new Reserve(), new Start(actor), new Ack(actor, START_SHA, exact),
                new Verify(actor, START_SHA, exact, draft.projection(), draft.configurationFingerprint()), new Save());
        List<Golden> goldens = List.of(
                new Golden("RESERVE", 536,
                        "8be1bcaaa5cfb60decd80fa9625e67e8e98cc20a068c10308a87bbbdcd0e5fb2",
                        "7fcd380a5a18e024d69df8c9b9e759b9863051f9b167ccce8f5c00bbe1afe7f7",
                        "c128f5f0a1d96dc8d2f6dce3a13457b4b0a795d880f06da8031d16a3195740c3"),
                new Golden("START", 576,
                        "4ffc552671115ef22c0c679e5ded7f776c8ded3f8a56bc43b633f2d8b1bc9d88",
                        "ce689df5d3090d1532ab56def5451f78cc038e2051957b9098d107b176a2ad28",
                        "948cf02f3891f6e77c07168f30e5816a5582225978afe3f163aea3a366925696"),
                new Golden("ACK", 931,
                        "10b27b3c264525a7d48f8f0580dd0b6ebe58fc518be4c0c7eea25fc8133c49a0",
                        "5a6a300b866bdfd1e5db5b283cb941ef9b885a3a53b2a91792a1aeb0e51d653a",
                        "e716a30361bb9115731fd999222643cf03f2789d4f0ae132664a35d94ab70ca6"),
                new Golden("VERIFY", 1025,
                        "0885ea3da114e0c97784ee4dbc41052759e11e9f821476f03e19ad18f615b91d",
                        "029686895953876e4d36d14601028184a35b08e6cbf0164a4c007822a09bb413",
                        "d4d295b80697722fab95fa85e104e616e0cd95fd91dba4c9b6ceb2ac51988640"),
                new Golden("SAVE", 536,
                        "8469b6e73f2c6aaa2e52abcabf2f9f215cedadc4b712b0d9da5709662baa61e2",
                        "e9642f4d58ddf4553fa272d67a1bca7c7113e14ea13c0ef91cdf4c873bef95d3",
                        "06f52b4a2c708d31762e6f3624c7be4d979495b2bdaa1941b586c1ce232caefe"));
        assertThat(SourceCatalogIntentCodec.statementSha256(original))
                .isEqualTo("1653a209085fa582e0888504f3de0b8ba3e1c6ebea16679b30faf37aead3477b");
        for (int index = 0; index < actions.size(); index++) {
            var encoded = SourceCatalogIntentCodec.encodeIntent(original, SUBJECT, actions.get(index), DEADLINE);
            var golden = goldens.get(index);
            assertThat(encoded.canonicalOriginalBody().size()).isEqualTo(golden.bytes());
            assertThat(Sha256Digests.sha256Hex(encoded.canonicalOriginalBody().toByteArray()))
                    .as(golden.name()).isEqualTo(golden.bodySha());
            assertThat(hex(encoded.operationId().toByteArray())).isEqualTo(golden.operation());
            assertThat(hex(encoded.intentSha256().toByteArray())).isEqualTo(golden.digest());
            LOG.info("JAVA_CATALOG_DDL_{}_BODY={}", golden.name(),
                    hex(encoded.canonicalOriginalBody().toByteArray()));
        }
    }

    @Test
    void changedOriginalActorOrTargetCannotBecomeSameAuthority() {
        var original = original();
        var draft = original.draft();
        var actor = new ProviderActor("19".repeat(32), 3);
        var other = new ProviderActor("1a".repeat(32), 3);
        var start = SourceCatalogIntentCodec.encodeIntent(original, SUBJECT, new Start(actor), DEADLINE);
        var changed = SourceCatalogIntentCodec.encodeIntent(original, SUBJECT, new Start(other), DEADLINE);
        assertThat(SourceCatalogIntentCodec.startSha256(original, other))
                .isNotEqualTo(SourceCatalogIntentCodec.startSha256(original, actor));
        assertThat(changed.operationId()).isEqualTo(start.operationId());
        assertThat(changed.intentSha256()).isNotEqualTo(start.intentSha256());
        assertThatThrownBy(() -> new DraftIntent("another-query", original.tenant(), original.principal(),
                original.owner(), original.expectedPrevious(), draft)).isInstanceOf(IllegalArgumentException.class);
        var wrong = new TransferObject(draft.target().target().acknowledged("other"), "77".repeat(32));
        assertThatThrownBy(() -> SourceCatalogIntentCodec.encodeIntent(original, SUBJECT,
                new Ack(actor, START_SHA, wrong), DEADLINE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void reservedRootRecoveryAnchorIsNeverOrdinaryDdlOwner() {
        var original = original();
        var prior = original.owner().anchor();
        var root = new ExecutionAnchor("system/root-recovery/v1", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        assertThatThrownBy(() -> new DdlOwner(root, original.owner().coordinatorCertificate(),
                original.owner().enrollmentRevision())).isInstanceOf(IllegalArgumentException.class);
        assertThat(prior.executionId()).isEqualTo(original.queryId());
    }

    @Test
    void ordinaryDdlExecutionIdRejectsExcessScalarsAndLossyUtf16BeforeEncoding() {
        var owner = original().owner();
        for (String id : List.of("q".repeat(129), "q" + Character.MIN_HIGH_SURROGATE,
                Character.MIN_LOW_SURROGATE + "q", "q" + (char) 0)) {
            var anchor = new ExecutionAnchor(id, "coord", "inc", 3, Instant.ofEpochSecond(1),
                    Instant.ofEpochSecond(200));
            assertThatThrownBy(() -> new DdlOwner(anchor, owner.coordinatorCertificate(), owner.enrollmentRevision()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void nativeOwnerIsMandatoryOnlyForFormatConnectorsAndBindsTheStatement() {
        var managed = new NativeFormatOwner(true, ByteString.copyFromUtf8("managed"));
        var external = new NativeFormatOwner(false, ByteString.EMPTY);
        for (String provider : List.of("iceberg", "paimon")) {
            assertThatThrownBy(() -> formatIntent(provider, CatalogType.CONNECTOR, Optional.empty()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> formatIntent(provider, CatalogType.INTERNAL, Optional.of(managed)))
                    .isInstanceOf(IllegalArgumentException.class);
            var first = formatIntent(provider, CatalogType.CONNECTOR, Optional.of(managed));
            var second = formatIntent(provider, CatalogType.CONNECTOR, Optional.of(external));
            assertThat(SourceCatalogIntentCodec.statementSha256(first))
                    .isNotEqualTo(SourceCatalogIntentCodec.statementSha256(second));
        }
        assertThatThrownBy(() -> formatIntent("lance", CatalogType.CONNECTOR, Optional.of(external)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static DraftIntent formatIntent(String provider, CatalogType type, Optional<NativeFormatOwner> owner) {
        var base = original();
        var projection = new CatalogProjection("lake", provider, "catalog-inc", type,
                CatalogState.ACTIVE, CatalogUse.SERVING, 1, List.of("tenant"), Optional.empty(), owner);
        return new DraftIntent(base.queryId(), base.tenant(), base.principal(), base.owner(),
                base.expectedPrevious(), new CatalogDraft(projection, base.draft().target(),
                base.draft().configurationFingerprint()));
    }

    @Test
    void dropBindsOriginalRevisionAndHasNoProviderTransfer() {
        var original = original();
        var intent = new SourceCatalogIntentCodec.DropIntent(original.queryId(), original.tenant(),
                original.principal(), original.owner(), "11".repeat(32), "lake", "catalog-inc", 1);
        assertThat(SourceCatalogIntentCodec.statementSha256(intent))
                .isEqualTo("9065e21040be9fa606ec4dd09b823c26102b54ff68d4de945abfba1062d02848");
        var encoded = SourceCatalogIntentCodec.encodeDrop(intent, SUBJECT, DEADLINE);
        assertThat(hex(encoded.operationId().toByteArray()))
                .isEqualTo("a78e69b05ff91dc4212cac29097dcc00e3c3e33f9b33757f3924d85cd03a2924");
        var other = new SourceCatalogIntentCodec.DropIntent(original.queryId(), original.tenant(),
                original.principal(), original.owner(), "11".repeat(32), "lake", "catalog-inc", 2);
        var changed = SourceCatalogIntentCodec.encodeDrop(other, SUBJECT, DEADLINE);
        assertThat(changed.operationId()).isEqualTo(encoded.operationId());
        assertThat(changed.intentSha256()).isNotEqualTo(encoded.intentSha256());
    }

    private static DraftIntent original() {
        var storage = new CatalogStorageContract("lance", 1, CatalogRouting.REQUIRE_STANDARD_BINDING,
                CatalogRouting.REQUIRE_STANDARD_BINDING, CatalogRouting.REQUIRE_STANDARD_BINDING);
        var projection = new CatalogProjection("lake", "lance", "catalog-inc", CatalogType.CONNECTOR,
                CatalogState.ACTIVE, CatalogUse.SERVING, 1, List.of("tenant"), Optional.of(storage), Optional.empty());
        String key = "private/catalog-config/" + Sha256Digests.sha256Hex("lake".getBytes(StandardCharsets.UTF_8))
                + "/" + Sha256Digests.sha256Hex("catalog-inc".getBytes(StandardCharsets.UTF_8))
                + "/1/" + "15".repeat(32) + ".json";
        var target = new TransferTarget(new ExactObjectRevision.Target(StorageType.S3, "44".repeat(32), key, 42),
                "15".repeat(32));
        var owner = new DdlOwner(new ExecutionAnchor("create-catalog", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        return new DraftIntent("create-catalog", "tenant", "writer", owner, Optional.empty(),
                new CatalogDraft(projection, target, "2c".repeat(32)));
    }

    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }
}
