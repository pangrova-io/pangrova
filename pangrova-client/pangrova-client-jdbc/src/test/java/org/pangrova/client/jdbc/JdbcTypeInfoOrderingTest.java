package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.schema.CanonicalTypeDeclarations;

import java.util.ArrayList;
import java.util.Comparator;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcTypeInfoOrderingTest {
    private record TypeEntry(int code, String name) {}

    @Test
    void jdbcTypeInfoIsOrderedByDataTypeAndKeepsExistingTies() throws Exception {
        var expected = CanonicalTypeDeclarations.published().stream()
                .map(type -> new TypeEntry(type.sqlType(), type.sqlTypeName()))
                .sorted(Comparator.comparingInt(TypeEntry::code))
                .toList();
        try (var peer = new NativeMetadataProtocolPeer(); var connection = peer.connect();
             var types = connection.getMetaData().getTypeInfo()) {
            var actual = new ArrayList<TypeEntry>();
            assertThat(types.getMetaData().getColumnCount()).isEqualTo(18);
            while (types.next()) {
                actual.add(new TypeEntry(types.getInt("DATA_TYPE"), types.getString("TYPE_NAME")));
            }
            assertThat(actual).containsExactlyElementsOf(expected);
            assertThat(peer.commands()).isEmpty();
        }
    }
}
