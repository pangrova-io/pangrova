package org.pangrova.connector.api.write;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InitialWriteIdentityTest {

    @Test
    void canonicalizesCaseAndRejectsZeroDigest() {
        String digest = "a".repeat(64);
        assertThat(new InitialWriteIdentity(digest.toUpperCase(java.util.Locale.ROOT)).sha256())
                .isEqualTo(digest);
        assertThatThrownBy(() -> new InitialWriteIdentity("0".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nonzero");
        assertThat(new InitialWriteIdentity("F".repeat(64)).sha256()).isEqualTo("f".repeat(64));
    }

    @Test
    void refusesMalformedDigest() {
        assertThatThrownBy(() -> new InitialWriteIdentity("not-a-digest"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SHA-256");
    }
}
