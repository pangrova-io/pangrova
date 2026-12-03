package org.pangrova.common.client.metadata;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MetadataNamePatternTest {
    @Test
    void ordinaryJdbcPatternsPreserveUnicodeEscapesAndCase() {
        assertThat(MetadataNamePattern.compile(null).matches("")).isTrue();
        assertThat(MetadataNamePattern.compile("").matches("")).isTrue();
        assertThat(MetadataNamePattern.compile("").matches("raw")).isFalse();
        assertThat(MetadataNamePattern.compile("raw%").matches("raw_archive")).isTrue();
        assertThat(MetadataNamePattern.compile("raw%").matches("RAW_archive")).isFalse();
        assertThat(MetadataNamePattern.compile("a\\_%").matches("a_one")).isTrue();
        assertThat(MetadataNamePattern.compile("a\\_%").matches("ab_one")).isFalse();
        assertThat(MetadataNamePattern.compile("湖_").matches("湖😀")).isTrue();
        assertThat(MetadataNamePattern.compile("湖_").matches("湖")).isFalse();
        assertThat(MetadataNamePattern.compile("name\\").matches("name\\")).isTrue();
        assertThat(MetadataNamePattern.compile("100\\%").matches("100%")).isTrue();
        assertThat(MetadataNamePattern.compile("%end").matches("first\nend")).isTrue();
        assertThat(MetadataNamePattern.compile("a%bc%d").matches("axbcyd")).isTrue();
    }
}
