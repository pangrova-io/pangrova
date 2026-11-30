package org.pangrova.connector.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.LiteralKind;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Base64;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/** Old Workers reject scoped revisions; new Workers only accept exact, canonical table-bound terms. */
final class IcebergReclusterScope {
    private static final String PREFIX = "p1:";
    private static final int MAX_TOKEN = 4096;
    private static final int MAX_TERMS = 32;

    private IcebergReclusterScope() {}

    static String bind(Table table, String revision, List<PartitionTerm> terms) {
        if (terms.isEmpty() || terms.size() > MAX_TERMS) throw invalid();
        var values = new TreeMap<Integer, String>();
        for (var term : terms) {
            var field = table.schema().findField(term.column());
            if (field == null || !field.name().equals(term.column())) throw invalid();
            requireIdentity(table, field);
            var value = exactValue(field.type(), term);
            String json = value == null ? "null" : SingleValueParser.toJson(field.type(), value);
            if (json.length() > MAX_TOKEN || values.put(field.fieldId(), json) != null) throw invalid();
        }
        try {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                out.writeUTF(revision);
                out.writeInt(values.size());
                for (var entry : values.entrySet()) {
                    out.writeInt(entry.getKey());
                    out.writeUTF(entry.getValue());
                }
            }
            String token = PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(buffer.toByteArray());
            if (token.length() > MAX_TOKEN) throw invalid();
            return token;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static boolean current(String revision, String token) {
        if (revision.equals(token)) return true;
        if (token == null || token.length() > MAX_TOKEN || !token.startsWith(PREFIX)) return false;
        try (var in = new DataInputStream(new ByteArrayInputStream(
                Base64.getUrlDecoder().decode(token.substring(PREFIX.length()))))) {
            return revision.equals(in.readUTF());
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid RECLUSTER revision", malformed);
        }
    }

    static Expression filter(Table table, String revision, String token) {
        if (revision.equals(token)) return Expressions.alwaysTrue();
        if (token == null || token.length() > MAX_TOKEN || !token.startsWith(PREFIX)) {
            throw new IllegalStateException("Iceberg clustering metadata changed after admission");
        }
        byte[] bytes = Base64.getUrlDecoder().decode(token.substring(PREFIX.length()));
        if (!token.equals(PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes))) throw invalid();
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (!revision.equals(input.readUTF())) {
                throw new IllegalStateException("Iceberg clustering metadata changed after admission");
            }
            return readTerms(table, input);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid RECLUSTER revision", malformed);
        }
    }

    private static Expression readTerms(Table table, DataInputStream input) throws IOException {
        int count = input.readInt();
        if (count < 1 || count > MAX_TERMS) throw invalid();
        int previousId = 0;
        Expression result = Expressions.alwaysTrue();
        for (int i = 0; i < count; i++) {
            int id = input.readInt();
            var field = table.schema().findField(id);
            if (id <= previousId || field == null) throw invalid();
            requireIdentity(table, field);
            String json = input.readUTF();
            Object value = json.equals("null") ? null : SingleValueParser.fromJson(field.type(), json);
            if (value != null && !json.equals(SingleValueParser.toJson(field.type(), value))) throw invalid();
            var part = value == null ? Expressions.isNull(field.name()) : Expressions.equal(field.name(), value);
            result = Expressions.and(result, part);
            previousId = id;
        }
        if (input.available() != 0) throw invalid();
        return result;
    }

    private static void requireIdentity(Table table, Types.NestedField field) {
        Schema schema = table.schema();
        if (!schema.columns().contains(field) || table.spec().fields().stream()
                .noneMatch(p -> p.sourceId() == field.fieldId() && p.transform().isIdentity())) {
            throw invalid();
        }
    }

    private static Object exactValue(Type type, PartitionTerm term) {
        if (term.kind() == LiteralKind.NULL && term.text().isEmpty()) return null;
        return switch (type.typeId()) {
            case INTEGER -> Math.toIntExact(Long.parseLong(require(term, LiteralKind.INTEGER)));
            case LONG -> Long.parseLong(require(term, LiteralKind.INTEGER));
            case BOOLEAN -> {
                String text = require(term, LiteralKind.BOOLEAN);
                if (!text.equals("true") && !text.equals("false")) throw invalid();
                yield Boolean.parseBoolean(text);
            }
            case STRING -> require(term, LiteralKind.STRING);
            case DATE -> Math.toIntExact(LocalDate.parse(require(term, LiteralKind.DATE)).toEpochDay());
            case UUID -> UUID.fromString(require(term, LiteralKind.UUID));
            case DECIMAL -> {
                if (term.kind() != LiteralKind.INTEGER && term.kind() != LiteralKind.DECIMAL) throw invalid();
                var decimal = (Types.DecimalType) type;
                var value = new BigDecimal(term.text()).setScale(decimal.scale(), java.math.RoundingMode.UNNECESSARY);
                if (value.precision() > decimal.precision()) throw invalid();
                yield value;
            }
            default -> throw invalid();
        };
    }

    private static String require(PartitionTerm term, LiteralKind kind) {
        if (term.kind() != kind) throw invalid();
        return term.text();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid or unsupported Iceberg RECLUSTER identity partition scope");
    }
}
