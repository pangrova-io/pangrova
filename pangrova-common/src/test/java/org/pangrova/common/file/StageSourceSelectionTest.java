package org.pangrova.common.file;

import org.pangrova.common.enums.StageSourceSelectionMode;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageSourceSelectionTest {
    @Test
    void currentAndExactRoundTripOneCanonicalShapeAndOrder() throws Exception {
        var json = JsonMapperFactory.create();
        var paths = new ArrayList<>(List.of("z.pdf", "a.jpg"));
        var current = StageSourceSelection.discoverCurrent(paths);
        paths.clear();
        assertThat(current.sources()).extracting(StageSourceSelection.Source::relativePath)
                .containsExactly("a.jpg", "z.pdf");
        assertThat(current.relativePaths()).containsExactly("a.jpg", "z.pdf");
        assertThat(current.requireSource("z.pdf").immutableVersionId()).isNull();
        assertThatThrownBy(() -> current.requireSource("not-requested.txt")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> current.sources().clear()).isInstanceOf(UnsupportedOperationException.class);
        var currentJson = json.valueToTree(current);
        assertThat(currentJson.size()).isEqualTo(2);
        assertThat(currentJson.path("mode").textValue()).isEqualTo("DISCOVER_CURRENT");
        var currentWire = currentJson.path("sources").get(0);
        assertThat(currentWire.size()).isEqualTo(3);
        assertThat(currentWire.has("immutableVersionId")).isTrue();
        assertThat(currentWire.path("immutableVersionId").isNull()).isTrue();
        assertThat(currentWire.has("sizeBytes")).isTrue();
        assertThat(currentWire.path("sizeBytes").isNull()).isTrue();
        assertThat(json.readValue(json.writeValueAsBytes(current), StageSourceSelection.class)).isEqualTo(current);
        assertThat(json.readValue(CanonicalJsonMapper.writeValueAsStringUnchecked(current),
                StageSourceSelection.class)).isEqualTo(current);

        var expected = StageSourceSelection.expectedExact(List.of(
                new StageSourceSelection.Source("z.pdf", "opaque-version-2", 9L),
                new StageSourceSelection.Source("a.jpg", "opaque-version-1", 0L)));
        assertThat(expected.sources()).extracting(StageSourceSelection.Source::relativePath)
                .containsExactly("a.jpg", "z.pdf");
        var wire = json.valueToTree(expected);
        assertThat(wire.path("mode").textValue()).isEqualTo("EXPECTED_EXACT");
        assertThat(wire.path("sources").get(0).path("sizeBytes").longValue()).isZero();
        assertThat(json.readValue(json.writeValueAsBytes(expected), StageSourceSelection.class)).isEqualTo(expected);
        assertThat(json.readValue(CanonicalJsonMapper.writeValueAsStringUnchecked(expected),
                StageSourceSelection.class)).isEqualTo(expected);
    }

    @Test
    void rejectsAmbiguousOrUnboundedSelectionsBeforeUse() {
        var currentSource = new StageSourceSelection.Source("a.jpg", null, null);
        var exactSource = new StageSourceSelection.Source("a.jpg", "immutable-version", 7L);
        assertThatThrownBy(() -> StageSourceSelection.expectedExact(List.of(currentSource)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageSourceSelection(StageSourceSelectionMode.DISCOVER_CURRENT,
                List.of(exactSource))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of("a.jpg", "a.jpg")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StageSourceSelection.expectedExact(List.of(exactSource, exactSource)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(
                java.util.stream.IntStream.rangeClosed(0, StageSourceSelection.MAX_SOURCES)
                        .mapToObj(i -> "source-" + i).toList())).isInstanceOf(IllegalArgumentException.class);
        for (String version : List.of("", "null", "v".repeat(4097))) {
            assertThatThrownBy(() -> new StageSourceSelection.Source("a.jpg", version, 1L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new StageSourceSelection.Source("a.jpg", "v1", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageSourceSelection.Source("a.jpg", null, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageSourceSelection.Source("a.jpg", "v1", -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void preservesExactValidUnicodeAndRejectsLossyPathOrVersionIdentity() {
        String supplementary = new String(Character.toChars(0x1F60A));
        String nbsp = Character.toString(0x00A0);
        var paths = List.of("media/a b.jpg", "media/" + supplementary + ".jpg", nbsp + "file" + nbsp);
        assertThat(StageSourceSelection.discoverCurrent(paths).relativePaths())
                .containsExactlyElementsOf(paths.stream().sorted().toList());
        String unpairedHigh = Character.toString(Character.MIN_HIGH_SURROGATE);
        String unpairedLow = Character.toString(Character.MIN_LOW_SURROGATE);
        for (String invalidPath : List.of(" file.jpg", "file.jpg ", "media/" + unpairedHigh,
                "media/" + unpairedLow)) {
            assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of(invalidPath)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (String invalidVersion : List.of("version-" + unpairedHigh, "version-" + unpairedLow)) {
            assertThatThrownBy(() -> new StageSourceSelection.Source("file.jpg", invalidVersion, 1L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(new StageSourceSelection.Source("file.jpg", supplementary + "-version", 1L)
                .immutableVersionId()).isEqualTo(supplementary + "-version");
    }

    @Test
    void canonicalAndUnorderedFullRostersKeepTheExactWireIdentityWithoutMutableAliases() throws Exception {
        var paths = new ArrayList<String>();
        for (int index = 0; index < StageSourceSelection.MAX_SOURCES - 2; index++) {
            paths.add(String.format(java.util.Locale.ROOT, "media/%05d.bin", index));
        }
        String supplementary = "media/" + Character.toString(0x10000);
        String bmp = "media/" + Character.toString(0xE000);
        // Java UTF-16 compares the supplementary leading surrogate before this BMP character.
        paths.add(supplementary);
        paths.add(bmp);
        var sorted = paths.stream().sorted().map(path ->
                new StageSourceSelection.Source(path, "exact-version", 0L)).toList();
        var canonical = StageSourceSelection.expectedExact(sorted);
        var unordered = new ArrayList<>(sorted);
        java.util.Collections.shuffle(unordered, new java.util.Random(71));
        var historical = StageSourceSelection.expectedExact(unordered);
        unordered.clear();
        assertThat(historical).isEqualTo(canonical);
        assertThat(historical.intakeSha256()).isEqualTo(canonical.intakeSha256());
        assertThat(canonical.relativePaths()).endsWith(supplementary, bmp);
        assertThat(historical.requireSource(supplementary)).isEqualTo(canonical.requireSource(supplementary));
        var json = JsonMapperFactory.create();
        assertThat(json.readValue(json.writeValueAsBytes(historical), StageSourceSelection.class))
                .isEqualTo(canonical);
        var first = sorted.get(0);
        var middle = sorted.get(10);
        assertThatThrownBy(() -> StageSourceSelection.expectedExact(List.of(first, middle, first)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void wireRejectsMissingFieldsOldAliasesAndNumericCoercion() {
        var json = JsonMapperFactory.create();
        for (String value : List.of(
                "{\"paths\":[\"a.jpg\"]}",
                "{\"mode\":\"DISCOVER_CURRENT\",\"sources\":[{\"relativePath\":\"a.jpg\"}]}",
                "{\"mode\":\"DISCOVER_CURRENT\",\"sources\":[{\"relativePath\":\"a.jpg\","
                        + "\"immutableVersionId\":null,\"sizeBytes\":1}]}",
                "{\"mode\":\"EXPECTED_EXACT\",\"sources\":[{\"relativePath\":\"a.jpg\","
                        + "\"immutableVersionId\":\"v1\",\"sizeBytes\":\"1\"}]}",
                "{\"mode\":\"EXPECTED_EXACT\",\"sources\":[{\"relativePath\":\"a.jpg\","
                        + "\"immutableVersionId\":\"v1\",\"sizeBytes\":1.5}]}",
                "{\"mode\":\"EXPECTED_EXACT\",\"sources\":[{\"relativePath\":\"a.jpg\","
                        + "\"immutableVersionId\":\"v1\",\"sizeBytes\":true}]}")) {
            assertThatThrownBy(() -> json.readValue(value, StageSourceSelection.class))
                    .isInstanceOf(com.fasterxml.jackson.core.JsonProcessingException.class);
        }
    }
}
