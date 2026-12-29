package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MetadataListRequestTest {
    @Test
    void streamDefinitionRequestKeepsTheVersionedSchemaAndCheckedResultContract() {
        var schema = new MetadataReadSchema("streaming", "stream-definitions", 1);
        var scope = new StreamDefinitionClient.Scope("tenant", "reader", 1);
        MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> exact =
                MetadataListRequest.streamDefinitions(schema, scope, Optional.of("stream"));
        MetadataListRequest<List<StreamDefinitionClient.Definition>, IOException> all =
                MetadataListRequest.streamDefinitions(schema, scope, Optional.empty());
        assertEquals(schema, exact.schema());
        assertEquals(schema, all.schema());
        assertThrows(IllegalArgumentException.class, () -> MetadataListRequest.streamDefinitions(
                new MetadataReadSchema("streaming", "stream-definitions", 2), scope, Optional.empty()));
    }
}
