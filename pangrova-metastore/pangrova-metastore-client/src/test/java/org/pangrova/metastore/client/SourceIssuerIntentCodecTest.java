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
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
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
    private static final String ADMISSION_SHA = "7eea382912f4530f7211a78ac9056a36bc85968f901d39c259f8ba93fce0208c";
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
                new Golden("FREEZE", 133,
                        "9993451c8907f5514ee23731103accd7e9c73d8970ad19d7443c636844b75801",
                        "9507d7b21336de17b259ede53752e4a2dd1df08b21aea67e1fb659a8bc339863",
                        "5b4a71af6abdaa9d2d0c8fd89a48834a66652739d9d6b1c62db75561540c02f5"),
                new Golden("SUBJECT", 193,
                        "16a709c0b4ff2ab8cc7966fe11b9fb761634c8f59a0b74a58b72d37067cb605a",
                        "ef62c600145b1a948a264106e01b3d791f1fce4931812acffdd87007e4c319eb",
                        "da1cc6029092a5cfd26af56f3b64c783b2bc4005aa307be55143456f21464ed0"));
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
        assertThat(SourceIssuerIntentCodec.admissionCommitment(query, ADMITTED, EXPIRED)).isEqualTo(ADMISSION_SHA);
        assertThat(SourceIssuerIntentCodec.subjectCommitment(ISSUER, admission, Instant.ofEpochSecond(1), EXPIRED,
                STATEMENT)).isEqualTo("c3a8336d88964efcb4501688cf1516d7c3e588fa0978299b4bb9abe562844fc2");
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
        assertThatThrownBy(() -> new FrozenAdmission(new FreezeQuery(ISSUER, "revoke", OTHER_SESSION, 0,
                "08".repeat(32), PROPERTIES), ADMITTED, EXPIRED, ADMISSION_SHA))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.subject(ISSUER, admission, ADMITTED.plusNanos(1),
                EXPIRED, STATEMENT, EXPIRED)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SourceIssuerIntentCodec.propertiesCommitment(List.of(
                new Property(PropertyName.SCHEMA, "raw"), new Property(PropertyName.CATALOG, "lake"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static FreezeQuery query() {
        return new FreezeQuery(ISSUER, "revoke", SESSION, 0, "08".repeat(32), PROPERTIES);
    }

    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }
}
