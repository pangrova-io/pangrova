package org.pangrova.common.file;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RelativeObjectPathTest {
    @Test
    void objectAndListingPrefixHaveOneExactIdentityContract() {
        String path = "media/report " + new String(Character.toChars(0x1F60A)) + ".pdf";
        assertThat(RelativeObjectPath.require(path)).isEqualTo(path);
        assertThat(RelativeObjectPath.requirePrefix(path)).isEqualTo(path);
        assertThat(RelativeObjectPath.requirePrefix("")).isEmpty();
        assertThatThrownBy(() -> RelativeObjectPath.require("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RelativeObjectPath.requirePrefix(null)).isInstanceOf(IllegalArgumentException.class);
        for (String invalid : List.of(" media/report.pdf", "media/report.pdf ", "media//report.pdf",
                "media/" + Character.toString(Character.MIN_HIGH_SURROGATE))) {
            assertThatThrownBy(() -> RelativeObjectPath.require(invalid)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> RelativeObjectPath.requirePrefix(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
