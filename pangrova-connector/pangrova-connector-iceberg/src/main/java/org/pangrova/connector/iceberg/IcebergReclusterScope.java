package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.enums.IcebergTemporalPartitionKind;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** Scoped revisions are canonical, exact table-bound predicates. Unknown revisions fail closed. */
final class IcebergReclusterScope {
    private static final String EQUALITY_PREFIX = "p1:";
    private static final String RANGE_PREFIX = "p2:";
    private static final String DATE_TRANSFORM_PREFIX = "p3:";
    private static final String TIMESTAMP_TRANSFORM_PREFIX = "p4:";
    private static final String TIMESTAMP_IDENTITY_PREFIX = "p5:";
    private static final int MAX_TOKEN = 4096;
    private static final int MAX_TERMS = 32;

    private record TermKey(int fieldId, PartitionPredicateOperator operator) {}

    private record ParsedTerm(TermKey key, Expression expression, Object value) {}

    private static final Comparator<TermKey> TERM_ORDER = Comparator.comparingInt(TermKey::fieldId)
            .thenComparing(key -> key.operator().name());

    private IcebergReclusterScope() {}

    static String bind(Table table, String revision, List<PartitionTerm> terms) {
        if (terms.isEmpty() || terms.size() > MAX_TERMS) throw invalid();
        var values = new TreeMap<TermKey, String>(TERM_ORDER);
        var scope = new ScopeFields();
        for (var term : terms) {
            var field = table.schema().findField(term.column());
            if (field == null || !field.name().equals(term.column())) throw invalid();
            requireTopLevelPartition(table, field);
            requireOperator(field.type(), term.operator());
            var value = exactValue(field.type(), term);
            scope.add(field.fieldId(), term.operator(), value);
            String json = value == null ? "null" : SingleValueParser.toJson(field.type(), value);
            if (json.length() > MAX_TOKEN || values.put(new TermKey(field.fieldId(), term.operator()), json) != null) {
                throw invalid();
            }
        }
        String prefix = scope.prefix(table);
        try {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                out.writeUTF(revision);
                out.writeInt(values.size());
                for (var entry : values.entrySet()) {
                    out.writeInt(entry.getKey().fieldId());
                    // Equality-only revisions preserve the old exact byte layout.
                    if (!EQUALITY_PREFIX.equals(prefix)) out.writeUTF(entry.getKey().operator().name());
                    out.writeUTF(entry.getValue());
                }
            }
            String token = encode(prefix, buffer.toByteArray());
            if (token.length() > MAX_TOKEN) throw invalid();
            return token;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static boolean current(String revision, String token) {
        if (revision.equals(token)) return true;
        String prefix = prefix(token);
        if (prefix == null) return false;
        try (var in = new DataInputStream(new ByteArrayInputStream(decode(token, prefix)))) {
            return revision.equals(in.readUTF());
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid RECLUSTER revision", malformed);
        }
    }

    static Expression filter(Table table, String revision, String token) {
        if (revision.equals(token)) return Expressions.alwaysTrue();
        String prefix = prefix(token);
        if (prefix == null) {
            throw new IllegalStateException("Iceberg clustering metadata changed after admission");
        }
        byte[] bytes = decode(token, prefix);
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (!revision.equals(input.readUTF())) {
                throw new IllegalStateException("Iceberg clustering metadata changed after admission");
            }
            return readTerms(table, input, prefix);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid RECLUSTER revision", malformed);
        }
    }

    private static String prefix(String token) {
        if (token == null || token.length() > MAX_TOKEN) return null;
        if (token.startsWith(EQUALITY_PREFIX)) return EQUALITY_PREFIX;
        if (token.startsWith(RANGE_PREFIX)) return RANGE_PREFIX;
        if (token.startsWith(DATE_TRANSFORM_PREFIX)) return DATE_TRANSFORM_PREFIX;
        if (token.startsWith(TIMESTAMP_TRANSFORM_PREFIX)) return TIMESTAMP_TRANSFORM_PREFIX;
        return token.startsWith(TIMESTAMP_IDENTITY_PREFIX) ? TIMESTAMP_IDENTITY_PREFIX : null;
    }

    private static byte[] decode(String token, String prefix) {
        byte[] bytes = Base64.getUrlDecoder().decode(token.substring(prefix.length()));
        if (!token.equals(encode(prefix, bytes))) throw invalid();
        return bytes;
    }

    private static String encode(String prefix, byte[] bytes) {
        return prefix + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static Expression readTerms(Table table, DataInputStream input, String prefix) throws IOException {
        int count = input.readInt();
        if (count < 1 || count > MAX_TERMS) throw invalid();
        TermKey previous = null;
        var scope = new ScopeFields();
        Expression result = Expressions.alwaysTrue();
        for (int i = 0; i < count; i++) {
            var term = readTerm(table, input, !EQUALITY_PREFIX.equals(prefix));
            if (previous != null && TERM_ORDER.compare(previous, term.key()) >= 0) throw invalid();
            scope.add(term.key().fieldId(), term.key().operator(), term.value());
            result = Expressions.and(result, term.expression());
            previous = term.key();
        }
        if (input.available() != 0 || !prefix.equals(scope.prefix(table))) throw invalid();
        return result;
    }

    private static ParsedTerm readTerm(Table table, DataInputStream input, boolean rangeVersion) throws IOException {
        int id = input.readInt();
        var field = table.schema().findField(id);
        if (id <= 0 || field == null) throw invalid();
        requireTopLevelPartition(table, field);
        PartitionPredicateOperator operator = rangeVersion ? PartitionPredicateOperator.valueOf(input.readUTF()) : null;
        String json = input.readUTF();
        var isNull = json.equals("null");
        if (operator == null) operator = isNull ? PartitionPredicateOperator.IS_NULL : PartitionPredicateOperator.EQUAL;
        if (isNull != (operator == PartitionPredicateOperator.IS_NULL)) throw invalid();
        requireOperator(field.type(), operator);
        Object value = isNull ? null : SingleValueParser.fromJson(field.type(), json);
        if (!isNull && (value == null || !json.equals(SingleValueParser.toJson(field.type(), value)))) {
            throw invalid();
        }
        var key = new TermKey(id, operator);
        return new ParsedTerm(key, expression(field.name(), operator, value), value);
    }

    /** Common admission/decoder authority: one canonical prefix for exactly the proved partition scope. */
    private static final class ScopeFields {
        private final Map<Integer, EnumMap<PartitionPredicateOperator, Object>> fields = new HashMap<>();

        void add(int fieldId, PartitionPredicateOperator operator, Object value) {
            var terms = fields.computeIfAbsent(fieldId, ignored -> new EnumMap<>(PartitionPredicateOperator.class));
            if (terms.keySet().stream().anyMatch(prior -> !prior.compatibleWith(operator))) throw invalid();
            terms.put(operator, value);
        }

        String prefix(Table table) {
            boolean ranges = false;
            boolean dateTransformed = false;
            boolean timestampTransformed = false;
            boolean timestampIdentity = false;
            for (var entry : fields.entrySet()) {
                var field = table.schema().findField(entry.getKey());
                if (!hasIdentity(table, entry.getKey())) {
                    var kind = IcebergTemporalPartitionRange.requireAligned(table, field, entry.getValue());
                    dateTransformed = dateTransformed || kind == IcebergTemporalPartitionKind.DATE;
                    timestampTransformed = timestampTransformed || kind == IcebergTemporalPartitionKind.TIMESTAMP;
                } else if (isNonNullTimestampIdentity(field, entry.getValue())) {
                    timestampIdentity = true;
                }
                ranges = ranges || entry.getValue().keySet().stream().anyMatch(PartitionPredicateOperator::range);
            }
            if (timestampIdentity) return timestampIdentityPrefix(table, dateTransformed || timestampTransformed);
            if (timestampTransformed) return TIMESTAMP_TRANSFORM_PREFIX;
            if (dateTransformed) return DATE_TRANSFORM_PREFIX;
            return ranges ? RANGE_PREFIX : EQUALITY_PREFIX;
        }

        private static boolean isNonNullTimestampIdentity(Types.NestedField field,
                Map<PartitionPredicateOperator, Object> terms) {
            if (!(field.type() instanceof Types.TimestampType timestamp)
                    || terms.keySet().stream().allMatch(operator -> operator == PartitionPredicateOperator.IS_NULL)) {
                return false;
            }
            if (timestamp.shouldAdjustToUTC() || terms.values().stream()
                    .anyMatch(value -> value != null && !(value instanceof Long))) {
                throw invalid();
            }
            return true;
        }

        private String timestampIdentityPrefix(Table table, boolean hasTransformedScope) {
            // p5 is a distinct identity-only cohort: never reinterpret a
            // transformed range or activate unsupported literal types via decoding.
            if (hasTransformedScope || fields.entrySet().stream().anyMatch(entry ->
                    entry.getValue().values().stream().anyMatch(java.util.Objects::nonNull)
                            && !supportsExactIdentityValue(table.schema().findField(entry.getKey()).type()))) {
                throw invalid();
            }
            return TIMESTAMP_IDENTITY_PREFIX;
        }
    }

    private static boolean supportsExactIdentityValue(Type type) {
        return switch (type.typeId()) {
            case INTEGER, LONG, BOOLEAN, STRING, DATE, TIMESTAMP, UUID, DECIMAL -> true;
            default -> false;
        };
    }

    private static void requireOperator(Type type, PartitionPredicateOperator operator) {
        if (!operator.range()) return;
        switch (type.typeId()) {
            case INTEGER, LONG, DATE, DECIMAL, TIMESTAMP -> { }
            default -> throw invalid();
        }
    }

    private static Expression expression(String field, PartitionPredicateOperator operator, Object value) {
        return switch (operator) {
            case EQUAL -> Expressions.equal(field, value);
            case IS_NULL -> Expressions.isNull(field);
            case GREATER_THAN -> Expressions.greaterThan(field, value);
            case GREATER_THAN_OR_EQUAL -> Expressions.greaterThanOrEqual(field, value);
            case LESS_THAN -> Expressions.lessThan(field, value);
            case LESS_THAN_OR_EQUAL -> Expressions.lessThanOrEqual(field, value);
        };
    }

    private static void requireTopLevelPartition(Table table, Types.NestedField field) {
        Schema schema = table.schema();
        if (!schema.columns().contains(field) || table.spec().fields().stream()
                .noneMatch(p -> p.sourceId() == field.fieldId())) {
            throw invalid();
        }
    }

    private static boolean hasIdentity(Table table, int fieldId) {
        return table.spec().fields().stream()
                .anyMatch(p -> p.sourceId() == fieldId && p.transform().isIdentity());
    }

    private static Object exactValue(Type type, PartitionTerm term) {
        if (term.kind() == PartitionLiteralKind.NULL && term.text().isEmpty()) return null;
        return switch (type.typeId()) {
            case INTEGER -> Math.toIntExact(Long.parseLong(require(term, PartitionLiteralKind.INTEGER)));
            case LONG -> Long.parseLong(require(term, PartitionLiteralKind.INTEGER));
            case BOOLEAN -> {
                String text = require(term, PartitionLiteralKind.BOOLEAN);
                if (!text.equals("true") && !text.equals("false")) throw invalid();
                yield Boolean.parseBoolean(text);
            }
            case STRING -> require(term, PartitionLiteralKind.STRING);
            case DATE -> Math.toIntExact(LocalDate.parse(require(term, PartitionLiteralKind.DATE)).toEpochDay());
            case TIMESTAMP -> timestampMicros((Types.TimestampType) type, term);
            case UUID -> UUID.fromString(require(term, PartitionLiteralKind.UUID));
            case DECIMAL -> {
                if (term.kind() != PartitionLiteralKind.INTEGER && term.kind() != PartitionLiteralKind.DECIMAL) {
                    throw invalid();
                }
                var decimal = (Types.DecimalType) type;
                var value = new BigDecimal(term.text()).setScale(decimal.scale(), java.math.RoundingMode.UNNECESSARY);
                if (value.precision() > decimal.precision()) throw invalid();
                yield value;
            }
            default -> throw invalid();
        };
    }

    private static long timestampMicros(Types.TimestampType type, PartitionTerm term) {
        if (type.shouldAdjustToUTC()) throw invalid();
        String text = require(term, PartitionLiteralKind.TIMESTAMP).replace(' ', 'T');
        var timestamp = LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        if (timestamp.getNano() % 1000 != 0) throw invalid();
        long micros = org.apache.iceberg.util.DateTimeUtil.microsFromTimestamp(timestamp);
        if (!org.apache.iceberg.util.DateTimeUtil.timestampFromMicros(micros).equals(timestamp)) throw invalid();
        return micros;
    }

    private static String require(PartitionTerm term, PartitionLiteralKind kind) {
        if (term.kind() != kind) throw invalid();
        return term.text();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid or unsupported Iceberg RECLUSTER identity partition scope "
                + "(exact equality or ordered numeric/date/timezone-free microsecond timestamp range)");
    }
}
