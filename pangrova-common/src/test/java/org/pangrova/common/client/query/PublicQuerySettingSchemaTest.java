package org.pangrova.common.client.query;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PublicQuerySettingSchemaTest {
    // Explicit controlled test policy, not a production default or actual resource grant.
    private static final PublicQuerySettingSchema.NativeTuningBounds TEST_BOUNDS =
            new PublicQuerySettingSchema.NativeTuningBounds(64, 16, 1_000_000, 5, 1000,
                    128L << 20, 256L << 20, 16L << 20, 64L << 20, 16L << 20, 16L << 20, 64L << 20);
    private static final PublicQuerySettingSchema.Rule EAGER_RULE = new PublicQuerySettingSchema.IntegerRule(0, 4L << 20);
    private static final PublicQuerySettingSchema.Rule ORDER_RULE =
            new PublicQuerySettingSchema.EnumRule(List.of("ascending", "descending"));
    private static final Map<String, PublicQuerySettingSchema.Rule> DECLARATION =
            Map.of(PublicQuerySettingSchema.EAGER_FIRST_STRIPE_SETTING, EAGER_RULE, "read_order", ORDER_RULE);
    private static final PublicQuerySettingSchema.CatalogOwner OWNER = new PublicQuerySettingSchema.CatalogOwner(
            "lake.with.dot", "incarnation", 7, "22".repeat(32),
            PublicQuerySettingSchema.catalogDeclarationSha256("lake.with.dot", DECLARATION));
    private static final PublicQuerySettingSchema.CatalogSetting EAGER = new PublicQuerySettingSchema.CatalogSetting(
            OWNER, PublicQuerySettingSchema.EAGER_FIRST_STRIPE_SETTING, EAGER_RULE);
    private static final PublicQuerySettingSchema.CatalogSetting ORDER = new PublicQuerySettingSchema.CatalogSetting(
            OWNER, "read_order", ORDER_RULE);

    private static PublicQuerySettingSchema schema(List<PublicQuerySettingSchema.CatalogSetting> declarations) {
        return new PublicQuerySettingSchema("11".repeat(32), TEST_BOUNDS, declarations, 64, 16384);
    }

    @Test
    void exactOriginalComponentBoundariesRoundTripAcrossUnicodeAndQuotedDots() {
        var first = new PublicQuerySettingKey.Table("cat.with.dot", "schema", "表");
        var second = new PublicQuerySettingKey.Table("cat", "with.dot.schema", "表");
        // Previously both flattened to cat.with.dot.schema.表. The new framed
        // key preserves exact component boundaries, with independently computed bytes.
        assertEquals("branch.routing.AQAMY2F0LndpdGguZG90AAZzY2hlbWEAA-ihqA", first.branchPropertyKey());
        assertEquals("branch.routing.AQADY2F0AA93aXRoLmRvdC5zY2hlbWEAA-ihqA", second.branchPropertyKey());
        assertNotEquals(first.branchPropertyKey(), second.branchPropertyKey());
        assertEquals(first, PublicQuerySettingKey.branch(first.branchPropertyKey()));
        assertEquals(second, PublicQuerySettingKey.branch(second.branchPropertyKey()));
        assertThrows(IllegalArgumentException.class,
                () -> PublicQuerySettingKey.branch("branch.routing.cat.with.dot.schema.表"));
        assertThrows(IllegalArgumentException.class,
                () -> PublicQuerySettingKey.branch(first.branchPropertyKey() + "="));
        assertThrows(IllegalArgumentException.class,
                () -> PublicQuerySettingKey.branch(first.branchPropertyKey() + "AA"));
        assertThrows(IllegalArgumentException.class, () -> PublicQuerySettingKey.connector(first.branchPropertyKey()));
        assertThrows(IllegalArgumentException.class,
                () -> new PublicQuerySettingKey.Table("catalog\0", "schema", "table"));
        var connector = new PublicQuerySettingKey.CatalogSetting("lake.with.dot", "read_batch_rows");
        assertEquals(connector, PublicQuerySettingKey.connector(connector.propertyKey()));
    }

    @Test
    void catalogSettingRuleIsAnImmutableValueWithNoMutableAlias() {
        var inputs = new java.util.ArrayList<>(List.of("ascending", "descending"));
        var rule = new PublicQuerySettingSchema.EnumRule(inputs);
        var setting = new PublicQuerySettingSchema.CatalogSetting(OWNER, "read_order", rule);
        String before = PublicQuerySettingSchema.catalogDeclarationSha256(OWNER.catalog(),
                Map.of(setting.setting(), setting.rule()));
        inputs.clear();
        var stored = (PublicQuerySettingSchema.EnumRule) setting.rule();
        assertEquals(List.of("ascending", "descending"), stored.values());
        assertThrows(UnsupportedOperationException.class, () -> stored.values().clear());
        stored.require("ascending");
        assertThrows(IllegalArgumentException.class, () -> stored.require("unapproved"));
        assertEquals(before, PublicQuerySettingSchema.catalogDeclarationSha256(OWNER.catalog(),
                Map.of(setting.setting(), setting.rule())));
    }

    @Test
    void declarationResourceBoundsBeforeCopyOrHash() {
        var tooMany = new LinkedHashMap<String, PublicQuerySettingSchema.Rule>();
        for (int i = 0; i < 257; i++) {
            tooMany.put("value" + i, new PublicQuerySettingSchema.BooleanRule());
        }
        assertThrows(IllegalArgumentException.class, () -> PublicQuerySettingSchema.copyCatalogRules(tooMany));
        var literals = java.util.stream.IntStream.range(0, 256)
                .mapToObj(i -> String.format("%03d", i) + "x".repeat(253)).toList();
        assertThrows(IllegalArgumentException.class, () -> PublicQuerySettingSchema.catalogDeclarationSha256(
                "catalog", Map.of("setting", new PublicQuerySettingSchema.EnumRule(literals))));
    }

    @Test
    void preservesAllOriginalDeclaredNativeOptionsAndScopedNonsecretConnectorSettings() {
        var settings = new LinkedHashMap<String, String>();
        settings.put("catalog", "lake.with.dot");
        settings.put("schema", "raw");
        settings.put("timezone", "UTC");
        settings.put("locale", "zh-CN");
        for (String key : List.of("hash_probe_finish_early_on_empty_build", "hash_probe_string_dynamic_filter_pushdown",
                "adaptive_filter_reordering", "parallel_output_join_build_rows", "table_scan_scaled_processing",
                "preserve_dictionary_encoding")) {
            settings.put("velox." + key, "false");
        }
        settings.put("velox.max_drivers", "0");
        settings.put("velox.max_split_preload_per_driver", "2");
        settings.put("velox.abandon_partial_agg_min_rows", "100000");
        settings.put("velox.abandon_partial_agg_min_pct", "80");
        settings.put("velox.spill_num_partition_bits", "3");
        settings.put("velox.driver_cpu_time_slice_limit_ms", "100");
        settings.put("velox.min_spillable_reservation_pct", "10");
        settings.put("velox.spillable_reservation_growth_pct", "25");
        settings.put("velox.max_partial_agg_memory", "16777216");
        settings.put("velox.max_extended_partial_agg_memory", "67108864");
        settings.put("velox.spill_write_buffer_size", "4194304");
        settings.put("velox.shuffle_compression_min_bytes", "0");
        settings.put(EAGER.key(), "4194304");
        settings.put(ORDER.key(), "ascending");
        var branch = new PublicQuerySettingKey.Table("lake.with.dot", "raw", "orders");
        settings.put(branch.branchPropertyKey(), "dev");
        var schema = schema(List.of(EAGER, ORDER));
        var selected = schema.validate(settings);
        assertEquals(settings, selected.original());
        assertEquals(List.of(OWNER), selected.consultedCatalogs());
        assertEquals(List.of(branch), selected.branchTables());
        assertEquals(schema.commitment(), selected.globalSchemaSha256());
        assertEquals(schema.commitment(), schema(List.of(ORDER, EAGER)).commitment());
        assertEquals(Map.of(), schema.validate(Map.of()).original());
    }

    @Test
    void unknownSecretsInternalKeysMalformedNumbersAndForeignCatalogAreDeniedWithoutEcho() {
        var schema = schema(List.of(EAGER, ORDER));
        for (Map<String, String> input : List.of(Map.of("s3.secret-access-key", "sensitive-example"),
                Map.of("connector.unqualified", "secret"), Map.of("connector.eager_first_stripe_threshold_bytes", "0"), Map.of("hive.arbitrary", "secret"),
                Map.of("file.path", "/secret"), Map.of("pangrova.policy_context_hash", "11".repeat(32)),
                Map.of("tenant_id", "other"), Map.of("source.filter", "id=1"),
                Map.of("velox.max_drivers", "65"), Map.of("velox.max_drivers", "01"),
                Map.of("velox.max_drivers", "1junk"), Map.of("velox.max_drivers", "-0"),
                Map.of("velox.adaptive_filter_reordering", "TRUE"),
                Map.of("velox.driver_cpu_time_slice_limit_ms", "0"),
                Map.of("velox.spillable_reservation_growth_pct", "0"),
                Map.of("velox.max_partial_agg_memory", "134217728"), Map.of(EAGER.key(), "4194305"),
                Map.of(new PublicQuerySettingKey.CatalogSetting("other", "read_batch_rows").propertyKey(), "1"))) {
            var result = assertThrows(IllegalArgumentException.class, () -> schema.validate(input));
            assertEquals("Unsupported or invalid typed public query setting", result.getMessage());
        }
        assertEquals(Map.of("velox.max_drivers", "64"), schema.validate(Map.of("velox.max_drivers", "64")).original());
        assertEquals(Map.of(EAGER.key(), "0"), schema.validate(Map.of(EAGER.key(), "0")).original());
    }

    @Test
    void exactOwnerSchemaAndResourcePolicyCannotBeReplaced() {
        var current = schema(List.of(EAGER, ORDER));
        var changedOwner = new PublicQuerySettingSchema.CatalogOwner(OWNER.catalog(), OWNER.incarnation(), 8,
                OWNER.descriptorSha256(), OWNER.declarationSha256());
        var changed = new PublicQuerySettingSchema.CatalogSetting(changedOwner, EAGER.setting(), EAGER.rule());
        var changedOrder = new PublicQuerySettingSchema.CatalogSetting(changedOwner, ORDER.setting(), ORDER.rule());
        var newer = schema(List.of(changed, changedOrder));
        assertEquals(current.commitment(), newer.commitment());
        assertEquals(List.of(changedOwner), newer.validate(Map.of(changed.key(), "1")).consultedCatalogs());
        assertEquals(current.commitment(), schema(List.of()).commitment());
        assertThrows(IllegalArgumentException.class, () -> schema(List.of(EAGER)));
        assertNotEquals(current.commitment(), new PublicQuerySettingSchema("44".repeat(32), TEST_BOUNDS,
                List.of(EAGER, ORDER), 64, 16384).commitment());
        assertThrows(IllegalArgumentException.class, () -> schema(List.of(EAGER, changed)));
        assertThrows(IllegalArgumentException.class, () -> new PublicQuerySettingSchema.CatalogSetting(OWNER,
                "wrong", new PublicQuerySettingSchema.SqlPropertyRule("catalog")));
        assertThrows(IllegalArgumentException.class, () -> new PublicQuerySettingSchema("11".repeat(32),
                TEST_BOUNDS, List.of(), 1, 8).validate(Map.of("catalog", "lake")));
    }
}
