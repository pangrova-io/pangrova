package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class PaimonCatalogProposalTest {
    // SHA-256 of u32 big-endian domain length, the official 2.1.1 v1 domain, then the eight UTF-8 bytes "snapshot".
    private static final String VECTOR = "44e74ea7445eae553cd498a2628261375e1d5abc9529f7bf5ebaa88f0439f8db";
    // The former Paimon 1.4.1 domain must not be admitted as a 2.1.1 request.
    private static final String FORMER_SDK_VECTOR = "f7c8275046ee70c862ad923b87cd1ea183f0595f6c68fd71b6c6ff14b27929f6";

    @Test
    void acceptsOnlyExactCanonicalDomainSeparatedWireDigest() {
        assertThat(proposal("snapshot", VECTOR).requestDigest()).isEqualTo(VECTOR);
        for (String invalid : new String[] {null, "", " " + VECTOR, VECTOR.toUpperCase(Locale.ROOT),
                FORMER_SDK_VECTOR, "g" + VECTOR.substring(1), "0" + VECTOR.substring(1), VECTOR.substring(0, 63) + "0"}) {
            assertThatIllegalArgumentException().isThrownBy(() -> proposal("snapshot", invalid));
        }
        assertThatIllegalArgumentException().isThrownBy(() -> proposal("Snapshot", VECTOR));
    }

    private static PaimonCatalogProposal proposal(String wire, String digest) {
        return new PaimonCatalogProposal(new UUID(0, 1), "main",
                new CatalogObjectMembership.Scope("route", "s3://bucket/db/table"), new UUID(0, 2),
                0, "1".repeat(64), digest, wire.getBytes(StandardCharsets.UTF_8), "2".repeat(64));
    }
}
