package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.CloseSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.EncodedIssuerIntent;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Ordinary;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledCdc;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledQuality;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledRun;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Session;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.SetProperty;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact independent actual Rust original session/admission/attestation canonical vectors. */
final class SourceIssuerIntentCodecTest {
    private static final Issuer ISSUER = new Issuer(new Owner("tenant", "grant-owner"), "13".repeat(32), 1);
    private static final UUID SESSION = UUID.fromString("01010101-0101-0101-0101-010101010101");
    private static final UUID OTHER_SESSION = UUID.fromString("09090909-0909-0909-0909-090909090909");
    private static final List<Property> PROPERTIES = List.of(new Property(PropertyName.CATALOG, "lake"));
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final Instant ADMITTED = Instant.ofEpochSecond(10);
    private static final Instant EXPIRED = Instant.ofEpochSecond(11);
    private static final String ADMISSION_SHA = "f58f79d1eb3df0335182c2178c038b3e54e4ea13cff29b4558492dffd04fa210";
    private static final String ORDINARY_ADMISSION =
            "d0d25ae96b2afd2a6fa4b59a63c9a3f6f4a4b52ff7645d1c1d9d37de9531bfab";
    private static final String STATEMENT = "dfc1586a2097ed538e744a166a663d473f60a313b5238ce8df14459fc3a777c4";
    private static final String PROPERTIES_SHA = "c08f770182604aec09522573f75ce82dcd1bc2ba2cead0497d3a99d6bcac4ef2";

    private record Golden(String name, int size, String bodySha, String opSha, String intentSha) {}

    @Test
    void actualOriginalIssuerFiveCanonicalRustActionsAndCommitments() {
        var query = query();
        var admission = new FrozenAdmission(query, ADMITTED, EXPIRED, ADMISSION_SHA);
        var actions = List.of(
                SourceIssuerIntentCodec.session(ISSUER, new OpenSession(SESSION, "02".repeat(32), PROPERTIES, 1000),
                        DEADLINE),
                SourceIssuerIntentCodec.session(ISSUER, new SetProperty(SESSION, 0, "set",
                        new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("set", "coord", "inc", 3, ADMITTED, EXPIRED),
                                "19".repeat(32), 1),
                        new Property(PropertyName.SCHEMA, "raw")), DEADLINE),
                SourceIssuerIntentCodec.session(ISSUER, new CloseSession(SESSION), DEADLINE),
                SourceIssuerIntentCodec.freeze(query, DEADLINE),
                SourceIssuerIntentCodec.subject(ISSUER, admission, Instant.ofEpochSecond(1), EXPIRED, STATEMENT, EXPIRED));
        List<Golden> goldens = List.of(
                new Golden("OPEN", 126,
                        "6105a8f20e2771076420f61ab51c202fe34f8269347ffbfbedac2a998f03a3ad",
                        "25155dbf00ce238368de91e0721e487db55ad72c9c3623b23f50a103d3424c88",
                        "81255a2cef345c48a3cb407d182ac702962723cbf79306c09c1315f896d7d10e"),
                new Golden("SET", 162,
                        "9629d82725751a0dd553a86b4caacb1a1d1a0e3c2538ac9faa44b16672480ae0",
                        "2410db5cf34a5c0e773b1c2752bc66768e273c4328392eea67adec97fdc5473a",
                        "22cc9fe0ed7f861f59adc51916401c2af60746f2cab2bbf122ce0855483dadc6"),
                new Golden("CLOSE", 78,
                        "153c972254bd4aca52afa79adf7f1ee0ec677dfcf0af23dcc1a6efa3686a14d3",
                        "cbd1670946ba79fa382957fad38896ef368c5bf5211852e2eca39561bf676f1b",
                        "d7fe84c498ef90b0d34ed00fa85db269f5bbc3ac001e16ee170657f3cf253582"),
                new Golden("FREEZE", 134,
                        "4186dce1665ba35e1f3c7ca5a1b4da0a07d05a54a734ff8db81468dc93eab3cf",
                        "9507d7b21336de17b259ede53752e4a2dd1df08b21aea67e1fb659a8bc339863",
                        "784b918a61a9a50164e2dd919d559fd417376f0080b523135ca265a9f62de40e"),
                new Golden("SUBJECT", 193,
                        "7a92eddb829ffd4e5e0176bdbcf5c81d6dc03da3fff0c01f0be608c3922ae845",
                        "ef62c600145b1a948a264106e01b3d791f1fce4931812acffdd87007e4c319eb",
                        "61254655a6ecc839cb8d4ba2774b791fb3c78fcafb5973d45648e12f275642b7"));
        for (int i = 0; i < actions.size(); i++) {
            EncodedIssuerIntent actual = actions.get(i);
            Golden expected = goldens.get(i);
            assertThat(actual.canonicalOriginalBody().size()).as(expected.name()).isEqualTo(expected.size());
            assertThat(Sha256Digests.sha256Hex(actual.canonicalOriginalBody().toByteArray()))
                    .as(expected.name()).isEqualTo(expected.bodySha());
            assertThat(hex(actual.operationId().toByteArray())).isEqualTo(expected.opSha());
            assertThat(hex(actual.intentSha256().toByteArray())).isEqualTo(expected.intentSha());
        }
        assertThat(SourceIssuerIntentCodec.propertiesCommitment(PROPERTIES)).isEqualTo(PROPERTIES_SHA);
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(query))
                .isEqualTo("4ee27ec1c438a7abbb0a58b9baebbcfdcf1d0db5aeea97d42deebdf2396e55d8");
        assertThat(SourceIssuerIntentCodec.admissionCommitment(query, ADMITTED, EXPIRED)).isEqualTo(ADMISSION_SHA);
        assertThat(SourceIssuerIntentCodec.subjectCommitment(ISSUER, admission, Instant.ofEpochSecond(1), EXPIRED,
                STATEMENT)).isEqualTo("80220558ff07c1165d8600c33c539abec4b4394959eece09d17ca0ab08338d57");
    }

    @Test
    void ordinaryFreezeHasDistinctScopeAndAdmissionUnderTheOriginalQueryOperation() {
        var ordinary = new FreezeQuery(ISSUER, "revoke", new Ordinary(), "08".repeat(32), List.of());
        var intent = SourceIssuerIntentCodec.freeze(ordinary, DEADLINE);
        var session = SourceIssuerIntentCodec.freeze(query(), DEADLINE);
        assertThat(intent.operationId()).isEqualTo(session.operationId());
        assertThat(intent.canonicalOriginalBody().size()).isEqualTo(103);
        assertThat(Sha256Digests.sha256Hex(intent.canonicalOriginalBody().toByteArray()))
                .isEqualTo("97d869e9150632a96e035bdb3e7a9269d8c6ad9e53d8f0bcb5c9fd1f43c55900");
        assertThat(hex(intent.intentSha256().toByteArray()))
                .isEqualTo("8147a12e1c94922b14c36a2e5aceabab922f0a539ec18902f4e903883671e7be");
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(ordinary))
                .isEqualTo("e1cbea488e73856a15f468af9ce694999853f469ee0987d74c10ebcc4f594d9c");
        assertThat(SourceIssuerIntentCodec.admissionCommitment(ordinary, ADMITTED, DEADLINE))
                .isEqualTo(ORDINARY_ADMISSION);
        var selected = new FrozenAdmission(ordinary, ADMITTED, DEADLINE, ORDINARY_ADMISSION);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subject(ISSUER, selected, ADMITTED, EXPIRED,
                STATEMENT, EXPIRED)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subjectCommitment(ISSUER, selected, ADMITTED,
                EXPIRED, STATEMENT)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cdcWindowBindsThePhysicalOffsetAndTermWithoutCreatingAnotherExecution() {
        var run = new ScheduledCdc(19, 5, 8, 10, SESSION, 1, "02".repeat(32), "03".repeat(32), 2, 4, 9);
        var key = run.key("tenant");
        assertThat(key).isEqualTo("75442e9100b5f12d1bf441036be95e54bcc08a71b7cf410f7d1bb8ebda772d7a");
        assertThat(run.queryId("tenant")).isEqualTo("75442e91-00b5-812d-9bf4-41036be95e54");
        var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(ISSUER.owner(), run, key);
        assertThat(scoped).isEqualTo("70d93efd563e1262a551c9bc1e785319436b4f16829973c249d23168aaac8763");
        var next = new ScheduledCdc(20, 5, 8, 10, SESSION, 1, "02".repeat(32), "03".repeat(32), 2, 4, 10);
        assertThat(next.queryId("tenant")).isEqualTo(run.queryId("tenant"));
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(ISSUER.owner(), next, key)).isNotEqualTo(scoped);
        assertThatThrownBy(() -> new FreezeQuery(ISSUER, "foreign", run, key, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void scheduledRunBindsOneRuleWithoutMintingAnotherOccurrenceOnTakeover() {
        var actor = new Issuer(new Owner("tenant", "writer"), "13".repeat(32), 1);
        var at = Instant.ofEpochSecond(9);
        var term = new ScheduledQuality(13, 7, 9);
        var run = new ScheduledRun(term, 5, 6, 8, at);
        var id = SourceIssuerIntentCodec.scheduledRunId("tenant", 5, at);
        assertThat(id).isEqualTo("14701296-999c-8c1d-b257-a0e56e36c054");
        assertThat(SourceIssuerIntentCodec.scheduledRunKey("tenant", 5, at))
                .isEqualTo("14701296999cac1d3257a0e56e36c054782cc8a8d6e65159f57fc24de8ebd6d0");
        var raw = "02".repeat(32);
        var query = new FreezeQuery(actor, id, run, raw, List.of());
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(query))
                .isEqualTo("f8b5e1c79c52f65b69a067c26b05e1dd93eac395042910009c0fac3184a56c23");
        assertThat(SourceIssuerIntentCodec.admissionCommitment(query,
                Instant.ofEpochSecond(10), Instant.ofEpochSecond(100)))
                .isEqualTo("3315f45d8ef6e126795d15e63ea8e3dc4acf421bed4e6785463752926b5a2524");
        var changed = new ScheduledRun(new ScheduledQuality(14, 7, 9), 5, 6, 8, at);
        var replacement = new FreezeQuery(actor, id, changed, raw, List.of());
        var first = SourceIssuerIntentCodec.freeze(query, DEADLINE);
        var next = SourceIssuerIntentCodec.freeze(replacement, DEADLINE);
        assertThat(next.operationId()).isEqualTo(first.operationId());
        assertThat(next.intentSha256()).isNotEqualTo(first.intentSha256());
        assertThatThrownBy(() -> new ScheduledRun(term, 5, 6, 8, at.plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScheduledRun(term, 7, 6, 8, at))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FreezeQuery(actor, "other", run, raw, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FreezeQuery(actor, id, run, raw, PROPERTIES))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.admissionCommitment(query, at.minusSeconds(1), at))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void scheduledQualityBindsTheRustHolderAndOwnerScopeWithoutSessionAuthority() {
        var read = new ScheduledQuality(13, 7, 9);
        var owner = new Owner("tenant", "writer");
        var actor = new Issuer(owner, "13".repeat(32), 1);
        var raw = "02".repeat(32);
        var query = new FreezeQuery(actor, "query", read, raw, List.of());
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(query))
                .isEqualTo("76791bbcfb2509d98f969be198efd67aadf595b8273d1590821e9e55f6fe3638");
        assertThat(SourceIssuerIntentCodec.admissionCommitment(query,
                Instant.ofEpochSecond(10), Instant.ofEpochSecond(100)))
                .isEqualTo("c7977c386c1ec52a4ead04219256c046bb6549221e900e1f93db8d394bd52605");
        var original = SourceIssuerIntentCodec.freeze(query, DEADLINE);
        for (var other : List.of(new ScheduledQuality(14, 7, 9), new ScheduledQuality(13, 8, 9),
                new ScheduledQuality(13, 7, 10), new Ordinary())) {
            var replacement = new FreezeQuery(actor, "query", other, raw, List.of());
            var substituted = SourceIssuerIntentCodec.freeze(replacement, DEADLINE);
            assertThat(substituted.operationId()).isEqualTo(original.operationId());
            assertThat(substituted.intentSha256()).isNotEqualTo(original.intentSha256());
            assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(replacement))
                    .isNotEqualTo(SourceIssuerIntentCodec.scopedRequestCommitment(query));
        }
        assertThatThrownBy(() -> new ScheduledQuality(0, 7, 9)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScheduledQuality(13, -1, 9)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ScheduledQuality(13, 7, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FreezeQuery(actor, "query", read, raw, PROPERTIES))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void noImplicitSessionAndNoOrdinaryPropertyOrIdentityOverride() {
        var ordinary = new Ordinary();
        var raw = "08".repeat(32);
        assertThatThrownBy(() -> new Session(new UUID(0, 0), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Session(SESSION, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Session(SESSION, 4097)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FreezeQuery(ISSUER, "revoke", ordinary, raw, PROPERTIES))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.admissionCommitment(ISSUER.owner(), "revoke",
                ordinary, raw, PROPERTIES, ADMITTED, DEADLINE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.scopedRequestCommitment(ISSUER.owner(), ordinary,
                "AA".repeat(32))).isInstanceOf(IllegalArgumentException.class);
        var selected = new FreezeQuery(ISSUER, "revoke", new Session(SESSION, 0), raw, List.of());
        assertThatThrownBy(() -> new FrozenAdmission(selected, ADMITTED, DEADLINE, ORDINARY_ADMISSION))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(SourceIssuerIntentCodec.scopedRequestCommitment(new Owner("other", "grant-owner"), ordinary, raw))
                .isNotEqualTo(SourceIssuerIntentCodec.scopedRequestCommitment(ISSUER.owner(), ordinary, raw));
    }

    @Test
    void candidateOpenUuidChangesBodyButNotStableOriginalRetryIdentity() {
        var first = SourceIssuerIntentCodec.session(ISSUER, new OpenSession(SESSION, "02".repeat(32), PROPERTIES, 1000),
                DEADLINE);
        var retry = SourceIssuerIntentCodec.session(ISSUER,
                new OpenSession(OTHER_SESSION, "02".repeat(32), PROPERTIES, 1000), DEADLINE);
        assertThat(first.canonicalOriginalBody()).isNotEqualTo(retry.canonicalOriginalBody());
        assertThat(first.intentSha256()).isEqualTo(retry.intentSha256());
        assertThat(first.operationId()).isEqualTo(retry.operationId());
    }

    @Test
    void wrongOriginalTimePrincipalPropertiesAndSessionCannotBecomeSubject() {
        var query = query();
        var admission = new FrozenAdmission(query, ADMITTED, EXPIRED, ADMISSION_SHA);
        assertThatThrownBy(() -> new FrozenAdmission(query, ADMITTED.minusSeconds(1), EXPIRED, ADMISSION_SHA))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subject(new Issuer(new Owner("tenant", "foreign"),
                ISSUER.certificateSha256(), 1), admission, Instant.ofEpochSecond(1), EXPIRED, STATEMENT, EXPIRED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FrozenAdmission(new FreezeQuery(ISSUER, "revoke", new Session(OTHER_SESSION, 0),
                "08".repeat(32), PROPERTIES), ADMITTED, EXPIRED, ADMISSION_SHA))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subject(ISSUER, admission, ADMITTED.plusNanos(1),
                EXPIRED, STATEMENT, EXPIRED)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.propertiesCommitment(List.of(
                new Property(PropertyName.SCHEMA, "raw"), new Property(PropertyName.CATALOG, "lake"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static FreezeQuery query() {
        return new FreezeQuery(ISSUER, "revoke", new Session(SESSION, 0), "08".repeat(32), PROPERTIES);
    }

    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }
}
