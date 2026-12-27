package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original canonical command36 reciprocal byte vectors. */
final class QueryJournalIntentCodecTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(20);
    private static final SourceCatalogIntentCodec.DdlOwner OWNER = new SourceCatalogIntentCodec.DdlOwner(
            new ExecutionAnchor("query", "coord", "inc", 5, Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)),
            "04".repeat(32), 6);
    private static final QueryJournalIntentCodec.ProviderActor ACTOR =
            new QueryJournalIntentCodec.ProviderActor("16".repeat(32), 3);

    private record Golden(int action, int bytes, String bodySha, String opSha, String intentSha) {}

    @Test
    void exactInitialAndTerminalActionBytesRemainOneCanonicalProtocol() {
        var event = UUID.fromString("08080808-0808-0808-0808-080808080808");
        var target = target(event, "06".repeat(32));
        var draft = new QueryJournalIntentCodec.Draft(OWNER, new SourceIssuerIntentCodec.Owner("tenant", "writer"),
                "07".repeat(32), "09".repeat(32), "0a".repeat(32), Optional.of("0b".repeat(32)), true,
                600_000, event, 11_000, "0c".repeat(32), target);
        var selector = draft.selector();
        assertThat(selector.draftSha256()).isEqualTo(
                "109bbd6e71aaf0e73745abfc692744313500505a2d4072129cf87569f7bf91dd");
        String start = QueryJournalIntentCodec.startCommitment(selector, ACTOR, target, false, DEADLINE);
        assertThat(start).isEqualTo("d4069802703d7649c43fa8d78cd4525768a19976dda72722d714f00838a8b00f");
        assertThat(QueryJournalIntentCodec.startCommitment(selector, ACTOR, target, false,
                DEADLINE.minusSeconds(1))).isNotEqualTo(start);
        var ref = new ObjectRef(target.target().acknowledged("v1"), target.contentSha256());
        var terminalEvent = UUID.fromString("24242424-2424-2424-2424-242424242424");
        var terminalTarget = target(terminalEvent, "25".repeat(32));
        var terminal = new QueryJournalIntentCodec.TerminalDraft(OWNER, QueryJournalIntentCodec.TerminalState.FINISHED,
                terminalEvent, 20_000, terminalTarget);
        var terminalSelector = terminal.selector();
        var terminalStart = QueryJournalIntentCodec.startCommitment(terminalSelector, ACTOR, terminalTarget, true, DEADLINE);
        assertThat(terminalSelector.draftSha256()).isEqualTo(
                "c1a8bb9feb216cc6d689df2c691aa70a170ee7dfde8a65f0a84468da99322157");
        assertThat(terminalStart).isEqualTo("b49f85e7a7ad923e7b85daae85bc5fddd50fa18b212534e8f3c2aff5bd179844");
        var terminalRef = new ObjectRef(terminalTarget.target().acknowledged("v2"), terminalTarget.contentSha256());
        var actions = List.of(
                QueryJournalIntentCodec.reserve(draft, DEADLINE),
                QueryJournalIntentCodec.start(selector, ACTOR, false, DEADLINE),
                QueryJournalIntentCodec.acknowledge(selector, ACTOR, start, target, ref, false, DEADLINE),
                QueryJournalIntentCodec.verify(selector, ACTOR, start, target, ref, selector.draftSha256(), false,
                        DEADLINE),
                QueryJournalIntentCodec.commit(selector, OWNER, false, DEADLINE),
                QueryJournalIntentCodec.reserveTerminal(terminal, DEADLINE),
                QueryJournalIntentCodec.start(terminalSelector, ACTOR, true, DEADLINE),
                QueryJournalIntentCodec.acknowledge(terminalSelector, ACTOR, terminalStart, terminalTarget, terminalRef,
                        true, DEADLINE),
                QueryJournalIntentCodec.verify(terminalSelector, ACTOR, terminalStart, terminalTarget, terminalRef,
                        terminalSelector.draftSha256(), true, DEADLINE),
                QueryJournalIntentCodec.commit(terminalSelector, OWNER, true, DEADLINE));
        List<Golden> goldens = List.of(
                new Golden(2, 528, "1ed0efd37a018c28620a66f7747837927231d9db40bc186d4a46abeddcedd9b3",
                        "f4577965c3cef8201c1765ed04d72de8dc8a6dad0fc7188afae01d099828966d",
                        "cbddf3ab4a92211f59a1b94ca806c0012e1d679ab7e1596f3b6a49935eb55b85"),
                new Golden(3, 96, "e52da556f0f327044c307469204bd74fbcb5bee2ab66c99857b2828b38c77e39",
                        "15bc4cf1e0ea9857b3d10bf6e305b97230a7811edeb9d84814eeff28de7951ec",
                        "5e62cd232e2fe621b4d8b9d3262a8cdba34e27ba07f94215810a3bc741de73b1"),
                new Golden(4, 382, "275d7df8c331a3dbfb9e8aa2f836b5ef49bb0ffce99be02ead546a07c941b782",
                        "ecc4fa1fd7fa57ca742e65ffe44315bc96e11e39010c4c8761c9093367a46458",
                        "a683e69117dd34d74b082b6cfd95fe291c9cddda97828a0f7b2af2faef18e2f9"),
                new Golden(5, 414, "6745062c20895fc78f7ab29c92299ac6db7983766d0971d4451c2ea24989e515",
                        "052ef1af757083a202e751e4ff48489028982facb9b93fad289637c6d2e64f1f",
                        "d63548fc69542c0b06ea6157d92f07f65cd1313c23a4fcb3aefcb75175de0d5e"),
                new Golden(6, 123, "cf7ed6d642bfb28b7e7faf919df66023ee6b6b7af70e95f73df0dcbf1b16c953",
                        "cf29e051cec237828428f7c1c0ff7d92b06fab5791b7ded79d2b84fbdc8cd27a",
                        "a68cd2fb586ca19123539486e90cbbbe0c743c3ebc251bf67ba8341437626eb0"),
                new Golden(7, 343, "ba3d60f30d5a856ed8ae3258b8fbfc62fbf0f7b17dd996c346f3e7158e8e382a",
                        "adbb7769ae740b36a70a05e19300a34df4178c5707519b5e10ccedb1f3c9c04f",
                        "fec19c41d8e63c5cc8ae7b4c1ad4d5dcc97f208720d9c93f870cbceaa9458b79"),
                new Golden(8, 96, "aebc3312b81c441d10d78c87acde17416a512db7e1315ecaf3f6dbcf22abc9fe",
                        "752449c5e3dbd9cecd22d3540e43261c623997b1bdc556705fd3b87c0250e060",
                        "9f1f0b64a74f9f17eabe17744d2774aeb84341a64459f8e931e7a7e45c16905f"),
                new Golden(9, 382, "324370ad73f01c57c9c7bd0b607c3ac811d08d6a634e57da2b3ef0fa4b4e8d09",
                        "b993a9021e43bd673f6c31756eb9d16ffc2a50d5bf30a13549f6cdb53a7bea8e",
                        "1be86868804fef3c9c9713671e3f6ba4fff6ecc8247a3bdf4fea31550a9bfb33"),
                new Golden(10, 414, "c8049276bf3ebc90d007882d5dad9aaf56e1bdc881f60bf01b8646c7187a8de0",
                        "58a4e0e30180a723757a9b6e0c0ad51bcae4ceec1539a17a6b301593c1621213",
                        "9ce6ffcf4d4a0cd0de8b8defcf7cdad07464380793acc7efe2ee6ed2d8f87a5c"),
                new Golden(11, 123, "4a0a4973a1efd15284c015730c901265d72a241dd4036ed1735aa63ed513d5c4",
                        "5ef3daa2a3df161fb8f4d41c1c7f4e8f8d0ffa71baa68bfbb93af1084f9a4b32",
                        "8dc7d48a633e4646f918a3c30d7c9ce0cc8672c6c662dbca23a00536d59e10bc"));
        for (int i = 0; i < actions.size(); i++) {
            var actual = actions.get(i);
            var expected = goldens.get(i);
            assertThat(actual.action()).isEqualTo(expected.action());
            assertThat(actual.canonicalOriginalBody().size()).isEqualTo(expected.bytes());
            assertThat(Sha256Digests.sha256Hex(actual.canonicalOriginalBody().toByteArray())).isEqualTo(
                    expected.bodySha());
            assertThat(HexFormat.of().formatHex(actual.operationId().toByteArray())).isEqualTo(expected.opSha());
            assertThat(HexFormat.of().formatHex(actual.intentSha256().toByteArray())).isEqualTo(expected.intentSha());
        }
        assertThatThrownBy(() -> QueryJournalIntentCodec.verify(selector, ACTOR, start, target, ref,
                "44".repeat(32), false, DEADLINE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> QueryJournalIntentCodec.acknowledge(selector, ACTOR, start, target, terminalRef,
                false, DEADLINE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainedTargetUsesTheOriginalLengthAndDigestButNeverTrustsTheReadPath() {
        String scope = "05".repeat(32);
        var event = UUID.fromString("08080808-0808-0808-0808-080808080808");
        byte[] bytes = "original body".getBytes(StandardCharsets.UTF_8);
        var written = QueryJournalIntentCodec.providerTarget("journal", scope, StorageType.S3, "query", event, bytes);
        var original = new ObjectRef(written.target().acknowledged("v1"), written.contentSha256());
        var expected = QueryJournalIntentCodec.providerTarget("journal", scope, StorageType.S3, "query", event, original);
        assertThat(expected).isEqualTo(written);
        expected.requireMatches(original, bytes.length);
        var otherPath = new ExactObjectRevision.Target(StorageType.OSS, "35".repeat(32), "wrong/path", bytes.length);
        var foreign = new ObjectRef(otherPath.acknowledged("v1"), original.contentSha256());
        var derived = QueryJournalIntentCodec.providerTarget("journal", scope, StorageType.S3, "query", event, foreign);
        assertThat(derived).isEqualTo(written);
        assertThatThrownBy(() -> derived.requireMatches(foreign, bytes.length))
                .isInstanceOf(IllegalArgumentException.class);
        for (var mismatch : List.of(
                QueryJournalIntentCodec.providerTarget("journal", scope, StorageType.S3, "other", event, original),
                QueryJournalIntentCodec.providerTarget("journal", scope, StorageType.S3, "query", new UUID(1, 2), original),
                QueryJournalIntentCodec.providerTarget("other", scope, StorageType.S3, "query", event, original))) {
            assertThatThrownBy(() -> mismatch.requireMatches(original, bytes.length))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> QueryJournalIntentCodec.providerTarget("journal/../other", scope,
                StorageType.S3, "query", event, original)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> expected.requireMatches(original, bytes.length - 1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void canonicalProviderEventIsPrefixOfOriginalReserveAndTargetIdentity() {
        var event = UUID.fromString("08080808-0808-0808-0808-080808080808");
        var fields = new QueryJournalIntentCodec.EventFields(OWNER,
                new SourceIssuerIntentCodec.Owner("tenant", "writer"), "07".repeat(32), "09".repeat(32),
                "0a".repeat(32), Optional.of("0b".repeat(32)), true, 600_000, event, 11_000,
                QueryJournalIntentCodec.eventAcceptanceSha256("0a".repeat(32), event));
        byte[] content = fields.canonicalBytes();
        assertThat(content).isEqualTo(new QueryJournalIntentCodec.EventFields(OWNER,
                new SourceIssuerIntentCodec.Owner("tenant", "writer"), "07".repeat(32), "09".repeat(32),
                "0a".repeat(32), Optional.of("0b".repeat(32)), true, 600_000, event, 11_000,
                fields.acceptanceSha256()).canonicalBytes());
        assertThat(QueryJournalIntentCodec.eventAcceptanceSha256("0a".repeat(32), event))
                .matches("[0-9a-f]{64}").isNotEqualTo("0".repeat(64));
        var target = QueryJournalIntentCodec.providerTarget("journal", "05".repeat(32), StorageType.S3,
                "query", event, content);
        assertThat(target.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(content));
        assertThat(target.target().objectKey()).isEqualTo("journal/"
                + Sha256Digests.sha256Hex("query".getBytes(StandardCharsets.UTF_8)) + "/"
                + event.toString().replace("-", "") + "/" + Sha256Digests.sha256Hex(content) + ".json");
        var draft = fields.withTarget(target);
        var reserve = fields.reserve(target, DEADLINE);
        assertThat(fields.terminal()).isFalse();
        assertThat(reserve).isEqualTo(QueryJournalIntentCodec.reserve(draft, DEADLINE));
        byte[] body = reserve.canonicalOriginalBody().toByteArray();
        assertThat(body[0]).isEqualTo((byte) 2);
        assertThat(java.util.Arrays.copyOfRange(body, 1, 1 + content.length)).isEqualTo(content);
        assertThat(body.length).isGreaterThan(1 + content.length);
        assertThat(draft.selector().draftSha256()).matches("[0-9a-f]{64}");
    }

    @Test
    void terminalProviderBytesBindTheOriginalOwnerStateAndEventBeforeTheExactTarget() {
        var event = UUID.fromString("24242424-2424-2424-2424-242424242424");
        var initial = "0c".repeat(32);
        String owner = "000571756572790005636f6f72640003696e630000000000000005" + "04".repeat(32)
                + "0000000000000006";
        var tags = java.util.Map.of(QueryJournalIntentCodec.TerminalState.FINISHED, "01",
                QueryJournalIntentCodec.TerminalState.FAILED, "02",
                QueryJournalIntentCodec.TerminalState.CANCELLED, "03");
        tags.forEach((state, tag) -> {
            var fields = new QueryJournalIntentCodec.TerminalFields(OWNER, state, event, 20_000L, initial);
            assertThat(fields.terminal()).isTrue();
            assertThat(fields.acceptanceSha256()).isEqualTo(initial);
            var body = fields.canonicalBytes();
            assertThat(HexFormat.of().formatHex(body))
                    .isEqualTo(owner + tag + "24".repeat(16) + "0000000000004e20");
            var target = QueryJournalIntentCodec.providerTarget("journal", "05".repeat(32), StorageType.OSS,
                    "query", event, body);
            var reservation = fields.reserve(target, DEADLINE);
            assertThat(reservation.action()).isEqualTo(7);
            assertThat(reservation.canonicalOriginalBody().substring(1, 1 + body.length).toByteArray())
                    .isEqualTo(body);
            assertThat(target.contentSha256()).isEqualTo(Sha256Digests.sha256Hex(body));
            QueryJournalIntentCodec.requireSelectedReserve(reservation.selector(), true, target,
                    reservation.canonicalOriginalBody());
            assertThatThrownBy(() -> QueryJournalIntentCodec.requireSelectedReserve(
                    reservation.selector(), false, target, reservation.canonicalOriginalBody()))
                    .isInstanceOf(IllegalArgumentException.class);
        });
        var finished = QueryJournalIntentCodec.TerminalState.FINISHED;
        assertThatThrownBy(() -> new QueryJournalIntentCodec.TerminalFields(
                OWNER, finished, event, 20_000, "00".repeat(32))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QueryJournalIntentCodec.TerminalFields(
                OWNER, finished, event, -1, initial)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QueryJournalIntentCodec.TerminalFields(
                OWNER, finished, new UUID(0, 0), 20_000, initial)).isInstanceOf(IllegalArgumentException.class);
    }

    private static ObjectTarget target(UUID event, String sha) {
        String key = "journal/" + Sha256Digests.sha256Hex("query".getBytes(StandardCharsets.UTF_8)) + "/"
                + event.toString().replace("-", "") + "/" + sha + ".json";
        return new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3, "05".repeat(32), key, 42), sha);
    }
}
