package org.pangrova.protocol.index;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.predicate.CompositeEqual;
import org.pangrova.protocol.v2.ComparableValue;
import org.pangrova.protocol.v2.IndexPredicate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompositePredicateCodecTest {
    @Test
    void completeTuplePreservesOrderAndExactTypesAcrossTheCanonicalWire() throws Exception {
        var tuple = new CompositeEqual(List.of("str", "int", "long"), List.of("\uD800\uDC00", -3, Long.MAX_VALUE));
        var wire = IndexPredicateProtoConverter.toProto(tuple);
        assertThat(wire.getColumn()).isEqualTo("str");
        assertThat(wire.getCompositeEqual().getValuesList()).extracting(ComparableValue::getValueCase)
                .containsExactly(ComparableValue.ValueCase.STRING_VALUE, ComparableValue.ValueCase.INT32_VALUE,
                        ComparableValue.ValueCase.INT64_VALUE);
        assertThat(IndexPredicateProtoConverter.fromProto(IndexPredicate.parseFrom(wire.toByteArray())))
                .isEqualTo(tuple);
    }

    @Test
    void incompleteAndUnsupportedTupleContractsCannotBeDecodedAsAnEquality() {
        var tuple = new CompositeEqual(List.of("a", "b"), List.of("x", 1L));
        var wire = IndexPredicateProtoConverter.toProto(tuple);
        assertThatThrownBy(() -> IndexPredicateProtoConverter.fromProto(wire.toBuilder().setColumn("b").build()))
                .isInstanceOf(IllegalArgumentException.class);
        var incomplete = wire.toBuilder();
        incomplete.getCompositeEqualBuilder().removeValues(1);
        assertThatThrownBy(() -> IndexPredicateProtoConverter.fromProto(incomplete.build()))
                .isInstanceOf(IllegalArgumentException.class);
        var unsupported = wire.toBuilder();
        unsupported.getCompositeEqualBuilder().setValues(1, ComparableValue.newBuilder().setDoubleValue(1.0));
        assertThatThrownBy(() -> IndexPredicateProtoConverter.fromProto(unsupported.build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CompositeEqual(List.of("a", "a"), List.of("x", 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CompositeEqual(List.of("a", "b"), List.of("\uD800", 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
