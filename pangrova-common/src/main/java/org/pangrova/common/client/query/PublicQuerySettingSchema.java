package org.pangrova.common.client.query;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import javax.annotation.concurrent.Immutable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Canonical non-secret public query setting declarations. This is a value/schema
 * codec, not an owner grant: the actual host must bind these declarations to its
 * current selected signed policy, catalog owner and execution resource limits.
 * Validation preserves the exact supplied strings for the original fingerprint.
 */
@Experimental
public final class PublicQuerySettingSchema {
    private static final String DOMAIN = "PANGROVA-PUBLIC-QUERY-SETTING-SCHEMA-V17\0";
    private static final String CATALOG_DOMAIN = "PANGROVA-PUBLIC-CATALOG-SETTING-DECLARATION-V17\0";
    private static final String NATIVE = "velox.";
    public static final String EAGER_FIRST_STRIPE_SETTING = "eager_first_stripe_threshold_bytes";
    public static final long DEFAULT_EAGER_FIRST_STRIPE_BYTES = 1024L * 1024;
    private static final int MAX_INCARNATION_BYTES = 2048;
    private static final int MAX_CATALOG_RULES = 256;
    private static final long MAX_CATALOG_DECLARATION_BYTES = 64 * 1024;

    /** Only the permitted immutable value records can implement a rule. */
    @Immutable
    public sealed interface Rule permits BooleanRule, IntegerRule, EnumRule, SqlPropertyRule {
        void require(String original);
        void append(DataOutputStream out) throws IOException;
    }

    public record BooleanRule() implements Rule {
        @Override
        public void require(String v) { if (!"true".equals(v) && !"false".equals(v)) throw invalid(); }
        @Override
        public void append(DataOutputStream out) throws IOException { out.writeByte(1); }
    }

    public record IntegerRule(long minimum, long maximum) implements Rule {
        public IntegerRule { if (minimum < 0 || maximum < minimum) throw invalid(); }
        @Override
        public void require(String v) {
            if (v == null || !v.matches("0|[1-9][0-9]{0,18}")) throw invalid();
            try {
                long n = Long.parseLong(v);
                if (n < minimum || n > maximum) throw invalid();
            } catch (NumberFormatException malformed) {
                throw invalid();
            }
        }
        @Override
        public void append(DataOutputStream out) throws IOException {
            out.writeByte(2);
            out.writeLong(minimum);
            out.writeLong(maximum);
        }
    }

    /** Only explicit, declared nonsecret literals, never a wildcard or arbitrary config string. */
    public record EnumRule(List<String> values) implements Rule {
        public EnumRule {
            if (values == null || values.isEmpty() || values.size() > 256) throw invalid();
            values = List.copyOf(values);
            String last = null;
            for (String v : values) {
                requireIdentifier(v, 256);
                if (last != null && last.compareTo(v) >= 0) throw invalid();
                last = v;
            }
        }
        @Override
        public void require(String v) { if (!values.contains(v)) throw invalid(); }
        @Override
        public void append(DataOutputStream out) throws IOException {
            out.writeByte(3);
            out.writeInt(values.size());
            for (String v : values) frame(out, v);
        }
    }

    /** Reuses the one original SQL property validator, including timezone and locale. */
    public record SqlPropertyRule(String property) implements Rule {
        public SqlPropertyRule { if (!SqlSessionProperties.isDurable(property)) throw invalid(); }
        @Override
        public void require(String v) { SqlSessionProperties.requireValue(property, v); }
        @Override
        public void append(DataOutputStream out) throws IOException {
            out.writeByte(5);
            frame(out, property);
        }
    }

    /** Exact actual current connector declaration identity, structural until independently selected. */
    public record CatalogOwner(String catalog, String incarnation, long descriptorRevision,
            String descriptorSha256, String declarationSha256) {
        public CatalogOwner {
            requireIdentifier(catalog, 1024);
            requireIdentifier(incarnation, MAX_INCARNATION_BYTES);
            if (descriptorRevision <= 0) throw invalid();
            requireDigest(descriptorSha256);
            requireDigest(declarationSha256);
        }
    }

    public record CatalogSetting(CatalogOwner owner, String setting, Rule rule) {
        public CatalogSetting {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(rule);
            new PublicQuerySettingKey.CatalogSetting(owner.catalog(), setting);
            if (rule instanceof SqlPropertyRule) throw invalid();
        }
        public String key() {
            return new PublicQuerySettingKey.CatalogSetting(owner.catalog(), setting).propertyKey();
        }
    }

    /** Structural resource bounds supplied by the independently selected operator policy. */
    public record CatalogResourceBounds(long maximumEagerFirstStripeBytes) {
        public CatalogResourceBounds {
            if (maximumEagerFirstStripeBytes < 0) throw invalid();
        }

        /** Only a factory with an actual DWIO scan may choose this declaration. */
        public Map<String, Rule> eagerFirstStripeDeclaration() {
            if (maximumEagerFirstStripeBytes < DEFAULT_EAGER_FIRST_STRIPE_BYTES) return Map.of();
            return Map.of(EAGER_FIRST_STRIPE_SETTING, new IntegerRule(0, maximumEagerFirstStripeBytes));
        }
    }

    /** Bounds must come from the actual qualified operator/Worker policy, not a caller's proposed grant. */
    public record NativeTuningBounds(int maximumLogicalDrivers, int maximumSplitPreload,
            int maximumPartialAggRows, int maximumSpillPartitionBits, int maximumCpuSliceMillis,
            long maximumPartialAggMemory, long maximumExtendedPartialAggMemory, long maximumSpillWriteBuffer,
            long maximumShuffleCompressionThreshold, long maximumEagerFirstStripeThreshold,
            long defaultPartialAggMemory, long defaultExtendedPartialAggMemory) {
        public NativeTuningBounds {
            if (maximumLogicalDrivers < 1 || maximumSplitPreload < 0 || maximumPartialAggRows < 0
                    || maximumSpillPartitionBits < 1 || maximumCpuSliceMillis < 1
                    || maximumPartialAggMemory < 1 || maximumExtendedPartialAggMemory < maximumPartialAggMemory
                    || maximumSpillWriteBuffer < 1 || maximumShuffleCompressionThreshold < 0
                    || maximumEagerFirstStripeThreshold < 0 || defaultPartialAggMemory < 1
                    || defaultExtendedPartialAggMemory < defaultPartialAggMemory
                    || defaultPartialAggMemory > maximumPartialAggMemory
                    || defaultExtendedPartialAggMemory > maximumExtendedPartialAggMemory) throw invalid();
        }
        public CatalogResourceBounds catalogResourceBounds() {
            return new CatalogResourceBounds(maximumEagerFirstStripeThreshold);
        }
    }

    public record Validated(Map<String, String> original, String globalSchemaSha256,
            List<CatalogOwner> consultedCatalogs, List<PublicQuerySettingKey.Table> branchTables) {
        public Validated {
            original = Map.copyOf(original);
            requireDigest(globalSchemaSha256);
            consultedCatalogs = List.copyOf(consultedCatalogs);
            branchTables = List.copyOf(branchTables);
        }
    }

    private record Definition(Rule rule, Optional<CatalogOwner> owner) {}

    private final Map<String, Definition> definitions;
    private final NativeTuningBounds nativeBounds;
    private final int maximumProperties;
    private final long maximumFramedBytes;
    private final String commitment;

    /** Builds a structural schema from already selected operator and complete catalog declarations. */
    public PublicQuerySettingSchema(String nativePolicySha256, NativeTuningBounds nativeBounds,
            List<CatalogSetting> connectorSettings, int maximumProperties, long maximumFramedBytes) {
        requireDigest(nativePolicySha256);
        this.nativeBounds = Objects.requireNonNull(nativeBounds);
        if (maximumProperties < 1 || maximumFramedBytes < 1 || maximumFramedBytes > Integer.MAX_VALUE
                || connectorSettings.size() > maximumProperties) throw invalid();
        this.maximumProperties = maximumProperties;
        this.maximumFramedBytes = maximumFramedBytes;
        var values = new TreeMap<String, Definition>();
        for (String key : List.of("catalog", "schema", "timezone", "locale")) {
            put(values, key, new SqlPropertyRule(key));
        }
        for (String key : List.of("hash_probe_finish_early_on_empty_build", "hash_probe_string_dynamic_filter_pushdown",
                "adaptive_filter_reordering", "parallel_output_join_build_rows", "table_scan_scaled_processing",
                "preserve_dictionary_encoding")) {
            put(values, NATIVE + key, new BooleanRule());
        }
        put(values, NATIVE + "max_drivers", new IntegerRule(0, nativeBounds.maximumLogicalDrivers()));
        put(values, NATIVE + "max_split_preload_per_driver", new IntegerRule(0, nativeBounds.maximumSplitPreload()));
        put(values, NATIVE + "abandon_partial_agg_min_rows", new IntegerRule(0, nativeBounds.maximumPartialAggRows()));
        put(values, NATIVE + "abandon_partial_agg_min_pct", new IntegerRule(0, 100));
        put(values, NATIVE + "spill_num_partition_bits", new IntegerRule(1, nativeBounds.maximumSpillPartitionBits()));
        put(values, NATIVE + "driver_cpu_time_slice_limit_ms",
                new IntegerRule(1, nativeBounds.maximumCpuSliceMillis()));
        put(values, NATIVE + "min_spillable_reservation_pct", new IntegerRule(0, 100));
        put(values, NATIVE + "spillable_reservation_growth_pct", new IntegerRule(1, 100));
        put(values, NATIVE + "max_partial_agg_memory", new IntegerRule(1, nativeBounds.maximumPartialAggMemory()));
        put(values, NATIVE + "max_extended_partial_agg_memory",
                new IntegerRule(1, nativeBounds.maximumExtendedPartialAggMemory()));
        put(values, NATIVE + "spill_write_buffer_size", new IntegerRule(1, nativeBounds.maximumSpillWriteBuffer()));
        put(values, NATIVE + "shuffle_compression_min_bytes",
                new IntegerRule(0, nativeBounds.maximumShuffleCompressionThreshold()));
        commitment = commitment(nativePolicySha256, values);
        var owners = new TreeMap<String, CatalogOwner>();
        var declarationRules = new TreeMap<String, Map<String, Rule>>();
        for (CatalogSetting setting : connectorSettings) {
            if (EAGER_FIRST_STRIPE_SETTING.equals(setting.setting())
                    && (!(setting.rule() instanceof IntegerRule range) || range.minimum() != 0
                    || range.maximum() < DEFAULT_EAGER_FIRST_STRIPE_BYTES
                    || range.maximum() > nativeBounds.maximumEagerFirstStripeThreshold())) {
                throw invalid();
            }
            var previous = owners.putIfAbsent(setting.owner().catalog(), setting.owner());
            if (previous != null && !previous.equals(setting.owner())) throw invalid();
            if (values.putIfAbsent(setting.key(), new Definition(setting.rule(),
                    Optional.of(setting.owner()))) != null) throw invalid();
            var rules = declarationRules.computeIfAbsent(setting.owner().catalog(), ignored -> new TreeMap<>());
            if (rules.putIfAbsent(setting.setting(), setting.rule()) != null) throw invalid();
        }
        owners.forEach((catalog, owner) -> {
            if (!Sha256Digests.equalSha256(owner.declarationSha256(),
                    catalogDeclarationSha256(catalog, declarationRules.get(catalog)))) {
                throw invalid();
            }
        });
        definitions = Map.copyOf(values);
    }

    /** The independently signed static/native schema, never a hash of unrelated catalog declarations. */
    public String commitment() { return commitment; }

    /** Bounds a plugin-owned declaration before copying, serializing or hashing it. */
    public static Map<String, Rule> copyCatalogRules(Map<String, Rule> rules) {
        if (rules == null || rules.size() > MAX_CATALOG_RULES) throw invalid();
        var selected = new TreeMap<String, Rule>();
        // Reserve the domain, count and maximum canonical catalog name frame.
        long bytes = CATALOG_DOMAIN.length() + 4L + 4 + 1024;
        for (var entry : rules.entrySet()) {
            if (selected.size() >= MAX_CATALOG_RULES) throw invalid();
            String name = entry.getKey();
            new PublicQuerySettingKey.CatalogSetting("catalog", name);
            var rule = entry.getValue();
            bytes += 4L + name.length();
            if (rule instanceof BooleanRule) {
                bytes += 1;
            } else if (rule instanceof IntegerRule) {
                bytes += 1L + 2L * Long.BYTES;
            } else if (rule instanceof EnumRule enumeration) {
                bytes += 5;
                for (String value : enumeration.values()) bytes += 4L + utf8(value).length;
            } else {
                throw invalid();
            }
            if (bytes > MAX_CATALOG_DECLARATION_BYTES || selected.putIfAbsent(name, rule) != null) throw invalid();
        }
        return Map.copyOf(selected);
    }

    /** Recomputes the complete typed nonsecret setting declaration of one immutable catalog owner. */
    public static String catalogDeclarationSha256(String catalog, Map<String, Rule> rules) {
        requireIdentifier(catalog, 1024);
        var sorted = new TreeMap<>(copyCatalogRules(rules));
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.write(CATALOG_DOMAIN.getBytes(StandardCharsets.US_ASCII));
            frame(out, catalog);
            out.writeInt(sorted.size());
            for (var entry : sorted.entrySet()) {
                new PublicQuerySettingKey.CatalogSetting(catalog, entry.getKey());
                if (entry.getValue() instanceof SqlPropertyRule) throw invalid();
                frame(out, entry.getKey());
                Objects.requireNonNull(entry.getValue()).append(out);
            }
            out.flush();
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Strict type/scope syntax, preserving every supplied raw byte value. Not an authorization. */
    public Validated validate(Map<String, String> raw) {
        if (raw.size() > maximumProperties) throw invalid();
        var consulted = new TreeMap<String, CatalogOwner>();
        var branchTables = new TreeMap<String, PublicQuerySettingKey.Table>();
        long bytes = 0;
        for (var entry : raw.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (key == null || value == null || (long) key.length() + value.length() > maximumFramedBytes - bytes) {
                throw invalid();
            }
            bytes = Math.addExact(bytes, Math.addExact(8L, (long) utf8(key).length + utf8(value).length));
            if (bytes > maximumFramedBytes) throw invalid();
            var definition = definitions.get(key);
            if (definition != null) {
                try {
                    definition.rule().require(value);
                } catch (RuntimeException malformed) {
                    throw invalid();
                }
                definition.owner().ifPresent(owner -> consulted.put(owner.catalog(), owner));
            } else if (key.startsWith(PublicQuerySettingKey.BRANCH_PREFIX)) {
                branchTables.put(key, PublicQuerySettingKey.branch(key));
                PublicQuerySettingKey.requireBranchName(value);
            } else {
                throw invalid();
            }
        }
        long partial = requested(raw, NATIVE + "max_partial_agg_memory", nativeBounds.defaultPartialAggMemory());
        long extended = requested(raw, NATIVE + "max_extended_partial_agg_memory",
                nativeBounds.defaultExtendedPartialAggMemory());
        if (extended < partial) throw invalid();
        return new Validated(raw, commitment, new ArrayList<>(consulted.values()),
                new ArrayList<>(branchTables.values()));
    }

    private static long requested(Map<String, String> raw, String key, long fallback) {
        return raw.containsKey(key) ? Long.parseLong(raw.get(key)) : fallback;
    }

    private static void put(Map<String, Definition> map, String key, Rule rule) {
        if (map.putIfAbsent(key, new Definition(rule, Optional.empty())) != null) throw invalid();
    }

    private String commitment(String nativePolicy, Map<String, Definition> sorted) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.write(DOMAIN.getBytes(StandardCharsets.US_ASCII));
            frame(out, nativePolicy);
            out.writeInt(maximumProperties);
            out.writeLong(maximumFramedBytes);
            // Exact branch key codec version and branch-name bound are part of the schema.
            out.writeByte(1);
            out.writeInt(PublicQuerySettingKey.MAX_BRANCH_NAME_BYTES);
            out.writeLong(nativeBounds.defaultPartialAggMemory());
            out.writeLong(nativeBounds.defaultExtendedPartialAggMemory());
            // This operator bound applies independently to every actual
            // catalog-owned eager metadata load; it is not a global user key.
            out.writeLong(nativeBounds.maximumEagerFirstStripeThreshold());
            out.writeInt(MAX_CATALOG_RULES);
            out.writeLong(MAX_CATALOG_DECLARATION_BYTES);
            out.writeInt(sorted.size());
            for (var entry : sorted.entrySet()) {
                frame(out, entry.getKey());
                var definition = entry.getValue();
                definition.rule().append(out);
                if (definition.owner().isPresent()) throw invalid();
            }
            out.flush();
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static void frame(DataOutputStream out, String value) throws IOException {
        byte[] raw = utf8(value);
        out.writeInt(raw.length);
        out.write(raw);
    }

    private static byte[] utf8(String value) {
        Objects.requireNonNull(value);
        try {
            var encoded = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .encode(java.nio.CharBuffer.wrap(value));
            byte[] raw = new byte[encoded.remaining()];
            encoded.get(raw);
            return raw;
        } catch (java.nio.charset.CharacterCodingException malformed) {
            throw invalid();
        }
    }

    private static void requireIdentifier(String value, int maxUtf8Bytes) {
        if (value == null || value.length() > maxUtf8Bytes || value.isBlank()
                || value.codePoints().anyMatch(Character::isISOControl)
                || utf8(value).length > maxUtf8Bytes) throw invalid();
    }

    private static void requireDigest(String value) {
        if (!Sha256Digests.isSha256Hex(value) || value.matches("0{64}")) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        // Never log the rejected key/value: unqualified input may be a secret.
        return new IllegalArgumentException("Unsupported or invalid typed public query setting");
    }
}
