package org.pangrova.streaming.cdc;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.write.ExactValueCoercion;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransportKey;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.types.primitive.VarcharType;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;

/**
 * Private source-to-target key observation for a caller's actual ordered target key declaration.
 * It does not infer target identity, producer affinity, target physical ownership or eligibility.
 * The existing single-range writer may use the exact value tuple without changing publication.
 */
@Internal
public final class CdcTargetKeyMatcher {

    private CdcTargetKeyMatcher() { }

    /**
     * Returns the exact non-null destination-domain tuple only when the declared transport key
     * and every required image agree. An unsupported declaration or a key change gives no observation.
     * The returned tuple is meaningful only within the caller's supplied immutable target declaration.
     */
    public static Optional<CdcRow> matchStableKey(TransportKey transportKey, CdcEnvelope event,
            List<Column> targetKey) {
        if (targetKey.isEmpty() || targetKey.size() != transportKey.fields().size() || !expectedImages(event)) {
            return Optional.empty();
        }
        var source = new HashMap<String, Object>();
        transportKey.fields().forEach(field -> source.put(field.name(), field.value()));
        var result = new LinkedHashMap<String, Object>();
        var fieldIds = new HashSet<Integer>();
        for (var column : targetKey) {
            if (result.containsKey(column.name()) || !source.containsKey(column.name())
                    || (column.fieldId().isPresent() && !fieldIds.add(column.fieldId().getAsInt()))) {
                return Optional.empty();
            }
            Object key = exactValue(source.get(column.name()), column);
            if (key == null || !matchesImage(event.before(), column, key)
                    || !matchesImage(event.after(), column, key)) {
                return Optional.empty();
            }
            result.put(column.name(), key);
        }
        return Optional.of(CdcRow.of(result));
    }

    private static boolean expectedImages(CdcEnvelope event) {
        return switch (event.operation()) {
            case INSERT -> event.before() == null && event.after() != null;
            case UPDATE -> event.before() != null && event.after() != null;
            case DELETE -> event.before() != null && event.after() == null;
        };
    }

    private static boolean matchesImage(CdcRow image, Column column, Object key) {
        return image == null || (image.containsColumn(column.name())
                && key.equals(exactValue(image.get(column.name()), column)));
    }

    private static Object exactValue(Object value, Column column) {
        if (value == null) {
            return null;
        }
        try {
            return switch (column.type()) {
                case TINYINT -> ExactValueCoercion.toByte(value, column.name());
                case SMALLINT -> ExactValueCoercion.toShort(value, column.name());
                case INTEGER -> ExactValueCoercion.toInt(value, column.name());
                case BIGINT -> ExactValueCoercion.toLong(value, column.name());
                case BOOLEAN -> value instanceof Boolean ? value : null;
                // Bounded/CHAR or unknown declarations may have other target string semantics.
                case VARCHAR -> VarcharType.UNBOUNDED.equals(column.parameterizedType())
                        && value instanceof String ? value : null;
                default -> null;
            };
        } catch (ConnectorException inexact) {
            return null;
        }
    }
}
